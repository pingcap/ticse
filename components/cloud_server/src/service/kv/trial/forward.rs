// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Passes a request to the store named by its metadata, for a client that
//! can't reach that store itself. Also passes the methods that this listener
//! doesn't have to the same store's grpcio listener.
//!
//! The request and its response pass through as they are, so this needs no
//! code for each method.

use std::{
    collections::HashMap,
    future::poll_fn,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use hyper::{
    Body, Request, Response, Uri,
    body::HttpBody,
    client::conn::SendRequest,
    header::{CONTENT_TYPE, HeaderName, TE},
};
use tikv::server::{
    Config, FORWARD_METADATA_KEY, KEYSPACE_ID_METADATA_KEY, metrics::GRPC_PROXY_MSG_COUNTER_VEC,
};
use tonic::{Status, body::BoxBody};

use super::dial::Dialer;

/// How long a request waits for a connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// The methods that can be forwarded, with their names in metrics. The other
/// methods are answered by the store that receives them.
fn metric_name(path: &str) -> Option<&'static str> {
    Some(match path.strip_prefix("/tikvpb.Tikv/")? {
        "BatchCommands" => "batch_commands",
        "Coprocessor" => "coprocessor",
        "KvBatchGet" => "kv_batch_get",
        "KvBatchRollback" => "kv_batch_rollback",
        "KvCheckSecondaryLocks" => "kv_check_secondary_locks",
        "KvCheckTxnStatus" => "kv_check_txn_status",
        "KvCleanup" => "kv_cleanup",
        "KvCommit" => "kv_commit",
        "KvDeleteRange" => "kv_delete_range",
        "KvGet" => "kv_get",
        "KvPessimisticLock" => "kv_pessimistic_lock",
        "KVPessimisticRollback" => "kv_pessimistic_rollback",
        "KvPrewrite" => "kv_prewrite",
        "KvResolveLock" => "kv_resolve_lock",
        "KvScan" => "kv_scan",
        "KvScanLock" => "kv_scan_lock",
        "KvTxnHeartBeat" => "kv_txn_heart_beat",
        "MvccGetByKey" => "mvcc_get_by_key",
        "MvccGetByStartTs" => "mvcc_get_by_start_ts",
        "ReadIndex" => "read_index",
        "SplitRegion" => "split_region",
        _ => return None,
    })
}

/// Whether a header belongs to the request itself. The others are for this
/// store, above all the one that names the target.
fn passes(name: &HeaderName) -> bool {
    name == CONTENT_TYPE
        || name == TE
        || name.as_str().starts_with("grpc-")
        || name == KEYSPACE_ID_METADATA_KEY
}

/// Holds a connection, or the turn to open it.
type Link = Arc<tokio::sync::Mutex<Option<SendRequest<Body>>>>;

#[derive(Default)]
struct Links {
    links: Vec<Link>,
    next: usize,
}

impl Links {
    /// Takes turns, and adds a link until there are `max`.
    fn pick(&mut self, max: usize) -> Link {
        if self.next == self.links.len() && self.next < max {
            self.links.push(Link::default());
        } else if self.next == self.links.len() {
            self.next = 0;
        }
        self.next += 1;
        self.links[self.next - 1].clone()
    }
}

/// Forwards the requests of one listener.
pub(super) struct Forwarder {
    dialer: Dialer,
    max_connections: usize,
    /// The store's own grpcio address, for methods that only it has.
    home: String,
    stores: Mutex<HashMap<String, Links>>,
}

impl Forwarder {
    pub(super) fn new(dialer: Dialer, cfg: &Config) -> Self {
        let home = match cfg.advertise_addr.as_str() {
            "" => &cfg.addr,
            addr => addr,
        };
        Self {
            dialer,
            max_connections: cfg.forward_max_connections_per_address,
            home: home.to_owned(),
            stores: Mutex::default(),
        }
    }

    /// Forwards a request that names another store. Gives the request back if
    /// this store is to answer it.
    pub(super) async fn forward(
        &self,
        mut req: Request<Body>,
    ) -> Result<Response<BoxBody>, Request<Body>> {
        let target = match req.headers().get(FORWARD_METADATA_KEY).map(|v| v.to_str()) {
            Some(Ok(target)) if !target.is_empty() => target.to_owned(),
            _ => return Err(req),
        };
        let Some(name) = metric_name(req.uri().path()) else {
            return Err(req);
        };
        let headers = std::mem::take(req.headers_mut());
        *req.headers_mut() = headers
            .iter()
            .filter(|(name, _)| passes(name))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        let reply = self.send(&target, req).await;
        GRPC_PROXY_MSG_COUNTER_VEC
            .with_label_values(&[name, if reply.is_ok() { "success" } else { "fail" }])
            .inc();
        Ok(reply.unwrap_or_else(|e| {
            debug!("forward kv rpc failed"; "request" => name, "target" => &target, "err" => %e);
            unavailable(&target, e)
        }))
    }

    /// Lets the store's grpcio listener answer the request.
    pub(super) async fn send_home(&self, mut req: Request<Body>) -> Response<BoxBody> {
        req.headers_mut().remove(FORWARD_METADATA_KEY);
        self.send(&self.home, req)
            .await
            .unwrap_or_else(|e| unavailable(&self.home, e))
    }

    async fn send(&self, target: &str, mut req: Request<Body>) -> io::Result<Response<BoxBody>> {
        let path = req.uri().path_and_query().map_or("/", |path| path.as_str());
        *req.uri_mut() = Uri::builder()
            .scheme(self.dialer.scheme())
            .authority(target)
            .path_and_query(path)
            .build()
            .map_err(io::Error::other)?;

        let link = {
            let mut stores = self.stores.lock().unwrap();
            let links = stores.entry(target.to_owned()).or_default();
            links.pick(self.max_connections)
        };
        let connect = async {
            let mut link = link.lock().await;
            if let Some(requests) = &mut *link {
                if poll_fn(|cx| requests.poll_ready(cx)).await.is_ok() {
                    return Ok(link);
                }
            }
            *link = None;
            *link = Some(self.dialer.connect(target).await?);
            Ok::<_, io::Error>(link)
        };
        let reply = tokio::time::timeout(CONNECT_TIMEOUT, connect)
            .await??
            .as_mut()
            .unwrap()
            .send_request(req);
        let reply = reply.await.map_err(io::Error::other)?;
        Ok(reply.map(|body| {
            body.map_err(|e| Status::from_error(Box::new(e)))
                .boxed_unsync()
        }))
    }
}

fn unavailable(target: &str, err: io::Error) -> Response<BoxBody> {
    Status::unavailable(format!("can't forward to {target}: {err}")).to_http()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_links_take_turns() {
        let mut links = Links::default();
        let first: Vec<_> = (0..3).map(|_| links.pick(3)).collect();
        assert_eq!(links.links.len(), 3);
        for _ in 0..2 {
            for link in &first {
                assert!(Arc::ptr_eq(link, &links.pick(3)));
            }
        }
        assert_eq!(links.links.len(), 3);
    }

    #[test]
    fn test_headers_of_this_store_stay_here() {
        for (name, expected) in [
            ("content-type", true),
            ("te", true),
            ("grpc-timeout", true),
            ("grpc-encoding", true),
            ("tikv-keyspace-id", true),
            ("tikv-forwarded-host", false),
            ("user-agent", false),
            ("authorization", false),
        ] {
            assert_eq!(passes(&HeaderName::from_static(name)), expected, "{name}");
        }
    }

    #[test]
    fn test_metric_names_follow_the_methods() {
        assert_eq!(metric_name("/tikvpb.Tikv/KvGet"), Some("kv_get"));
        assert_eq!(metric_name("/tikvpb.Tikv/BatchRaft"), None);
        assert_eq!(metric_name("/grpc.health.v1.Health/Check"), None);
    }
}
