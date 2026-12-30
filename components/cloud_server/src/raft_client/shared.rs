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

//! Sends Raft messages from the shared workers instead of over grpcio.

use std::{
    collections::HashMap,
    future::Future,
    io,
    marker::PhantomData,
    pin::Pin,
    sync::Arc,
    task::{Poll, ready},
    time::Duration,
};

use futures::Stream;
use hyper::{
    http::uri::{PathAndQuery, Uri},
    rt::Executor,
};
use kvproto::{raft_serverpb::Done, tikvpb::BatchRaftMessage};
use tikv_util::task_timer::timeout;
use tokio::sync::{oneshot, watch};
use tonic::client::Grpc;

use super::{BatchMessageBuffer, Buffer, Outbox};
use crate::service::shared::{Dialer, PackedRequests, Packing, Wire, Worker};

/// Follows which workers send Raft messages now.
pub(super) type Route = watch::Receiver<Option<Worker>>;

/// Which workers send Raft messages. None means grpcio.
pub(crate) struct RaftRoute {
    /// Other listeners to use, by store port, all on this host.
    peers: HashMap<u16, u16>,
    worker: watch::Sender<Option<Worker>>,
}

impl RaftRoute {
    pub(crate) fn new() -> io::Result<Arc<Self>> {
        #[cfg(feature = "goruntime-trial")]
        let peers = Self::peers_from_env()?;
        #[cfg(not(feature = "goruntime-trial"))]
        let peers = HashMap::new();
        Ok(Arc::new(Self {
            peers,
            worker: watch::channel(None).0,
        }))
    }

    /// Reads "store port:trial port" pairs separated by commas.
    #[cfg(feature = "goruntime-trial")]
    fn peers_from_env() -> io::Result<HashMap<u16, u16>> {
        let raw = std::env::var("CSE_RAFT_TRIAL_PEERS").unwrap_or_default();
        raw.split(',')
            .filter(|pair| !pair.is_empty())
            .map(|pair| {
                let (store, trial) = pair.split_once(':')?;
                Some((store.parse().ok()?, trial.parse().ok()?))
            })
            .collect::<Option<_>>()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "CSE_RAFT_TRIAL_PEERS must be STORE_PORT:TRIAL_PORT,...",
                )
            })
    }

    /// Moves every connection to these workers. Each store reconnects.
    pub(crate) fn send_with(&self, worker: Option<Worker>) {
        self.worker.send_replace(worker);
    }

    pub(super) fn watch(&self) -> Route {
        self.worker.subscribe()
    }

    /// Where to send this store's messages.
    pub(super) fn listener(&self, store: &str, worker: &Worker) -> String {
        let trial = store.rsplit_once(':').and_then(|(host, port)| {
            let port = self.peers.get(&port.parse().ok()?)?;
            Some(format!("{host}:{}", port + worker.is_goruntime() as u16))
        });
        trial.unwrap_or_else(|| store.to_owned())
    }
}

/// Why a stream to another store ended.
pub(super) enum End {
    Unreachable(String),
    Disconnected(String),
}

pub(super) struct Link {
    pub addr: String,
    pub dialer: Dialer,
    pub connect_timeout: Duration,
    pub packing: Option<Packing>,
}

impl Link {
    /// Connects and sends the queue's messages until the connection ends.
    /// Dropping this future ends the stream, so that the queue is free for
    /// another transport.
    pub(super) async fn run(self, outbox: Outbox<BatchMessageBuffer>) -> End {
        let (tx, rx) = oneshot::channel();
        let (_alive, dropped) = oneshot::channel();
        let batches = batches(outbox, dropped);
        self.dialer.clone().execute(async move {
            let _ = tx.send(self.stream(batches).await);
        });
        rx.await
            .unwrap_or_else(|_| End::Unreachable("the workers stopped".into()))
    }

    async fn stream(self, batches: impl Stream<Item = BatchRaftMessage> + Send + 'static) -> End {
        let connect = self.dialer.connect(&self.addr);
        let requests = match timeout(self.connect_timeout, connect).await {
            Ok(Ok(requests)) => requests,
            failed => return End::Unreachable(format!("{:?}", failed.map(|r| r.err()))),
        };
        let origin = Uri::builder()
            .scheme(self.dialer.scheme())
            .authority(self.addr)
            .path_and_query("/")
            .build();
        let origin = match origin {
            Ok(origin) => origin,
            Err(e) => return End::Unreachable(e.to_string()),
        };
        let requests = PackedRequests {
            requests,
            packing: self.packing,
        };
        let mut grpc = Grpc::with_origin(requests, origin);
        if let Err(e) = grpc.ready().await {
            return End::Unreachable(e.to_string());
        }
        let reply = grpc
            .client_streaming(
                tonic::Request::new(batches),
                PathAndQuery::from_static("/tikvpb.Tikv/BatchRaft"),
                Wire::<Done, BatchRaftMessage>(PhantomData),
            )
            .await;
        End::Disconnected(match reply {
            Ok(_) => "closed by the store".into(),
            Err(status) => status.to_string(),
        })
    }
}

fn batches(
    mut outbox: Outbox<BatchMessageBuffer>,
    mut dropped: oneshot::Receiver<()>,
) -> impl Stream<Item = BatchRaftMessage> + Send + 'static {
    futures::stream::poll_fn(move |cx| {
        if Pin::new(&mut dropped).poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        outbox.fill_msg(cx);
        if outbox.buffer.empty() {
            return Poll::Pending;
        }
        ready!(outbox.poll_due(cx));
        Poll::Ready(Some(outbox.buffer.take().0))
    })
}
