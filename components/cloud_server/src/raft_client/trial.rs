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

//! Sends Raft messages over the trial's HTTP/2 executors instead of grpcio.

use std::{
    collections::HashMap,
    future::Future,
    io,
    marker::PhantomData,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Poll, ready},
    time::Duration,
};

use futures::Stream;
use hyper::{
    client::conn,
    http::uri::{PathAndQuery, Uri},
    rt::Executor,
};
use kvproto::{raft_serverpb::Done, tikvpb::BatchRaftMessage};
use tidb_goruntime::proc;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    sync::{oneshot, watch},
};
use tonic::client::Grpc;

use super::{BatchMessageBuffer, Buffer, Outbox};
use crate::service::{TrialWire, TrialWorker};

/// Follows which executor sends Raft messages now.
pub(super) type Route = watch::Receiver<Option<TrialWorker>>;

/// Which executor sends Raft messages, and where the other stores' trial
/// listeners are. No executor means grpcio.
pub(crate) struct RaftTrial {
    /// Trial port by store port, all on this host.
    peers: HashMap<u16, u16>,
    worker: watch::Sender<Option<TrialWorker>>,
}

impl RaftTrial {
    /// Reads "store port:trial port" pairs separated by commas.
    pub(crate) fn from_env() -> io::Result<Arc<Self>> {
        let raw = std::env::var("CSE_RAFT_TRIAL_PEERS").unwrap_or_default();
        let peers = raw
            .split(',')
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
            })?;
        Ok(Arc::new(Self {
            peers,
            worker: watch::channel(None).0,
        }))
    }

    /// Moves every connection to this executor. Each store reconnects.
    pub(crate) fn send_with(&self, worker: Option<TrialWorker>) {
        self.worker.send_replace(worker);
    }

    pub(super) fn watch(&self) -> Route {
        self.worker.subscribe()
    }

    pub(super) fn listener(&self, store: &str, worker: &TrialWorker) -> Option<SocketAddr> {
        let mut addr: SocketAddr = store.parse().ok()?;
        let port = self.peers.get(&addr.port())?;
        addr.set_port(port + worker.is_goruntime() as u16);
        addr.ip().is_loopback().then_some(addr)
    }
}

/// Why a stream to another store ended.
pub(super) enum End {
    Unreachable(String),
    Disconnected(String),
}

pub(super) struct Link {
    pub addr: SocketAddr,
    pub worker: TrialWorker,
    pub window: u32,
    pub keepalive: Duration,
    pub keepalive_timeout: Duration,
    pub connect_timeout: Duration,
}

impl Link {
    /// Connects and sends the queue's messages until the connection ends.
    /// Dropping this future ends the stream, so that the queue is free for
    /// another transport.
    pub(super) async fn run(self, outbox: Outbox<BatchMessageBuffer>) -> End {
        let (tx, rx) = oneshot::channel();
        let (_alive, dropped) = oneshot::channel();
        let batches = batches(outbox, dropped);
        self.worker.clone().execute(async move {
            let _ = tx.send(self.connect(batches).await);
        });
        rx.await
            .unwrap_or_else(|_| End::Unreachable("the trial stopped".into()))
    }

    async fn connect(self, batches: impl Stream<Item = BatchRaftMessage> + Send + 'static) -> End {
        let limit = self.connect_timeout;
        if self.worker.is_goruntime() {
            match tokio::time::timeout(limit, proc::TcpStream::connect(self.addr)).await {
                Ok(Ok(io)) => self.stream(io, batches).await,
                failed => End::Unreachable(format!("{:?}", failed.map(|r| r.err()))),
            }
        } else {
            match tokio::time::timeout(limit, TcpStream::connect(self.addr)).await {
                Ok(Ok(io)) => {
                    if let Err(e) = io.set_nodelay(true) {
                        return End::Unreachable(e.to_string());
                    }
                    self.stream(io, batches).await
                }
                failed => End::Unreachable(format!("{:?}", failed.map(|r| r.err()))),
            }
        }
    }

    async fn stream<IO>(
        self,
        io: IO,
        batches: impl Stream<Item = BatchRaftMessage> + Send + 'static,
    ) -> End
    where
        IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let shake = conn::Builder::new()
            .http2_only(true)
            .http2_initial_stream_window_size(self.window)
            .http2_initial_connection_window_size(self.window)
            .http2_keep_alive_interval(self.keepalive)
            .http2_keep_alive_timeout(self.keepalive_timeout)
            .executor(self.worker.clone())
            .handshake(io)
            .await;
        let (requests, connection) = match shake {
            Ok(pair) => pair,
            Err(e) => return End::Unreachable(e.to_string()),
        };
        self.worker.execute(async move {
            if let Err(e) = connection.await {
                info!("raft trial connection closed"; "err" => %e);
            }
        });
        let origin = Uri::builder()
            .scheme("http")
            .authority(self.addr.to_string())
            .path_and_query("/")
            .build()
            .unwrap();
        let mut grpc = Grpc::with_origin(requests, origin);
        if let Err(e) = grpc.ready().await {
            return End::Unreachable(e.to_string());
        }
        let reply = grpc
            .client_streaming(
                tonic::Request::new(batches),
                PathAndQuery::from_static("/tikvpb.Tikv/BatchRaft"),
                TrialWire::<Done, BatchRaftMessage>(PhantomData),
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
