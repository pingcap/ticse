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

//! Connects to other stores from the workers.

use std::{io, sync::Arc, time::Duration};

use bytes::Bytes;
use hyper::{
    body::HttpBody,
    client::conn::{self, SendRequest},
    rt::Executor,
};
use security::{RpcConnector, SecurityManager};
use tidb_goruntime::proc;
use tikv::server::Config;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpStream, lookup_host},
};

use super::Worker;

trait Io: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

/// Opens HTTP/2 connections with the settings of the store's gRPC channels.
#[derive(Clone)]
pub(crate) struct Dialer {
    pub worker: Worker,
    tls: Option<Arc<RpcConnector>>,
    window: u32,
    keepalive: Duration,
    keepalive_timeout: Duration,
}

impl Dialer {
    pub(crate) fn new(worker: Worker, security: &SecurityManager, cfg: &Config) -> Self {
        Self {
            worker,
            tls: security.rpc_connector().map(Arc::new),
            window: cfg.grpc_stream_initial_window_size.0 as u32,
            keepalive: cfg.grpc_keepalive_time.0,
            keepalive_timeout: cfg.grpc_keepalive_timeout.0,
        }
    }

    pub(crate) fn scheme(&self) -> &'static str {
        if self.tls.is_some() { "https" } else { "http" }
    }

    /// Connects to a "host:port". Must run on the worker.
    pub(crate) async fn connect<B>(&self, addr: &str) -> io::Result<SendRequest<B>>
    where
        B: HttpBody<Data = Bytes> + Send + 'static,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let mut io = self.open(addr).await?;
        if let Some(tls) = &self.tls {
            let host = addr.rsplit_once(':').map_or(addr, |(host, _)| host);
            io = Box::new(tls.connect(io, host).await?);
        }
        let (requests, connection) = conn::Builder::new()
            .http2_only(true)
            .http2_initial_stream_window_size(self.window)
            .http2_initial_connection_window_size(self.window)
            .http2_keep_alive_interval(self.keepalive)
            .http2_keep_alive_timeout(self.keepalive_timeout)
            .executor(self.worker.clone())
            .handshake(io)
            .await
            .map_err(io::Error::other)?;
        let addr = addr.to_owned();
        self.worker.execute(async move {
            if let Err(e) = connection.await {
                info!("connection to a store closed"; "addr" => addr, "err" => %e);
            }
        });
        Ok(requests)
    }

    async fn open(&self, addr: &str) -> io::Result<Box<dyn Io>> {
        let mut result = Err(io::Error::new(io::ErrorKind::NotFound, "no address"));
        for addr in lookup_host(addr).await? {
            result = self.open_one(addr).await;
            if result.is_ok() {
                break;
            }
        }
        result
    }

    async fn open_one(&self, addr: std::net::SocketAddr) -> io::Result<Box<dyn Io>> {
        if self.worker.is_goruntime() {
            return Ok(Box::new(proc::TcpStream::connect(addr).await?));
        }
        let io = TcpStream::connect(addr).await?;
        io.set_nodelay(true)?;
        Ok(Box::new(io))
    }
}
