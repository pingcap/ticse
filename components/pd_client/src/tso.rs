// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

//! This module is the low-level mechanisms for getting timestamps from a PD
//! cluster. It should be used via the `get_tso` API in `PdClient`.
//!
//! Once a `TimestampOracle` is created, there will be two futures running in a
//! background working thread created automatically. The `get_timestamp` method
//! creates a oneshot channel whose transmitter is served as a
//! `TimestampRequest`. `TimestampRequest`s are sent to the working thread
//! through a bounded multi-producer, single-consumer channel. Every time the
//! first future is polled, it tries to exhaust the channel to get as many
//! requests as possible and sends a single `TsoRequest` to the PD server. The
//! other future receives `TsoResponse`s from the PD server and allocates
//! timestamps for the requests.

use std::{cell::RefCell, collections::VecDeque, pin::Pin, rc::Rc, thread};

use futures::{
    executor::block_on,
    join,
    prelude::*,
    task::{AtomicWaker, Context, Poll},
};
use grpcio::{CallOption, WriteFlags};
use kvproto::{
    pdpb::{GetClusterInfoRequest, PdClient},
    tsopb::{FindGroupByKeyspaceIdRequest, KeyspaceGroup, TsoClient, TsoRequest, TsoResponse},
};
use tikv_util::{box_err, error, info, sys::thread::StdThreadBuildWrapper};
use tokio::sync::{mpsc, oneshot, watch};
use txn_types::TimeStamp;

use crate::{metrics::PD_PENDING_TSO_REQUEST_GAUGE, Error, PdConnector, Result};

/// It is an empirical value.
const MAX_BATCH_SIZE: usize = 64;

const MAX_PENDING_COUNT: usize = 1 << 16;

struct TimestampRequest {
    sender: oneshot::Sender<TimeStamp>,
    count: u32,
}

/// The timestamp oracle (TSO) which provides monotonically increasing
/// timestamps.
pub struct TimestampOracle {
    /// The transmitter of a bounded channel which transports requests of
    /// getting a single timestamp to the TSO working thread. A bounded
    /// channel is used to prevent using too much memory unexpectedly.
    /// In the working thread, the `TimestampRequest`, which is actually a one
    /// channel sender, is used to send back the timestamp result.
    request_tx: mpsc::Sender<TimestampRequest>,
    close_rx: watch::Receiver<()>,
}

impl TimestampOracle {
    pub(crate) fn new(
        cluster_id: u64,
        pd_client: &PdClient,
        connector: PdConnector,
        call_option: CallOption,
    ) -> Result<TimestampOracle> {
        let mut tso_service_discovery = TsoServiceDiscovery::new(
            cluster_id,
            0,
            vec![],
            pd_client.clone(),
            connector,
            call_option.clone(),
        );
        // Update tso member first
        let tso_client = block_on(tso_service_discovery.get_tso_client())?;

        let (request_tx, request_rx) = mpsc::channel(MAX_BATCH_SIZE);
        let (rpc_sender, rpc_receiver) = tso_client.tso_opt(call_option)?;
        let (close_tx, close_rx) = watch::channel(());

        // Start a background thread to handle TSO requests and responses
        thread::Builder::new()
            .name("tso-worker".into())
            .spawn_wrapper(move || {
                block_on(run_tso(
                    cluster_id,
                    rpc_sender.sink_err_into(),
                    rpc_receiver.err_into(),
                    request_rx,
                    close_tx,
                ))
            })
            .expect("unable to create tso worker thread");

        // Start a background thread to check tso service member change
        // thread::Builder::new()
        //     .name("tso-service-discovery".into())
        //     .spawn_wrapper(move || block_on(tso_service_discovery.run(rpc_sender.sink_err_into())))
        //     .expect("unable to create tso worker thread");

        Ok(TimestampOracle {
            request_tx,
            close_rx,
        })
    }

    pub(crate) fn get_timestamp(
        &self,
        count: u32,
    ) -> impl Future<Output = Result<TimeStamp>> + 'static {
        let (request, response) = oneshot::channel();
        let request_tx = self.request_tx.clone();
        async move {
            request_tx
                .send(TimestampRequest {
                    sender: request,
                    count,
                })
                .await
                .map_err(|_| -> Error { box_err!("TimestampRequest channel is closed") })?;
            response.await.map_err(|_| Error::ChannelDrop {})
        }
    }

    pub(crate) fn closed(&self) -> impl Future<Output = ()> {
        let mut close_rx = self.close_rx.clone();
        async move {
            let _ = close_rx.changed().await;
        }
    }
}

async fn run_tso(
    cluster_id: u64,
    mut rpc_sender: impl Sink<(TsoRequest, WriteFlags), Error = Error> + Unpin,
    mut rpc_receiver: impl Stream<Item = Result<TsoResponse>> + Unpin,
    mut request_rx: mpsc::Receiver<TimestampRequest>,
    close_tx: watch::Sender<()>,
) {
    // The `TimestampRequest`s which are waiting for the responses from the PD
    // server
    let pending_requests = Rc::new(RefCell::new(VecDeque::with_capacity(MAX_PENDING_COUNT)));

    // When there are too many pending requests, the `send_request` future will
    // refuse to fetch more requests from the bounded channel. This waker is
    // used to wake up the sending future if the queue containing pending
    // requests is no longer full.
    let sending_future_waker = Rc::new(AtomicWaker::new());

    let mut request_stream = TsoRequestStream {
        cluster_id,
        request_rx: &mut request_rx,
        pending_requests: pending_requests.clone(),
        self_waker: sending_future_waker.clone(),
    }
    .map(Ok);

    let send_requests = async move {
        rpc_sender.send_all(&mut request_stream).await?;
        rpc_sender.close().await?;
        Ok(())
    };

    let receive_and_handle_responses = async move {
        while let Some(Ok(resp)) = rpc_receiver.next().await {
            let mut pending_requests = pending_requests.borrow_mut();

            // Wake up the sending future blocked by too many pending requests as we are
            // consuming some of them here.
            if pending_requests.len() >= MAX_PENDING_COUNT {
                sending_future_waker.wake();
            }

            allocate_timestamps(&resp, &mut pending_requests)?;
            PD_PENDING_TSO_REQUEST_GAUGE.set(pending_requests.len() as i64);
        }
        Ok(())
    };

    let (send_res, recv_res): (Result<()>, Result<()>) =
        join!(send_requests, receive_and_handle_responses);
    let _ = close_tx.send(());
    info!("TSO worker terminated"; "sender_cause" => ?send_res.err(), "receiver_cause" => ?recv_res.err());
}

pub(crate) struct TsoServiceDiscovery {
    cluster_id: u64,
    keyspace_id: u32, // use 0 as default keyspace group
    addrs: Vec<String>,
    selected_idx: usize,
    failure_count: usize,
    primary_addr: String,
    primary_tso_client: Option<TsoClient>,
    pd_client: PdClient,
    connector: PdConnector,
    call_option: CallOption,
}

impl TsoServiceDiscovery {
    fn new(
        cluster_id: u64,
        keyspace_id: u32,
        addrs: Vec<String>,
        pd_client: PdClient,
        connector: PdConnector,
        call_option: CallOption,
    ) -> TsoServiceDiscovery {
        TsoServiceDiscovery {
            cluster_id,
            keyspace_id,
            addrs,
            primary_addr: String::new(),
            primary_tso_client: None,
            selected_idx: 0,
            failure_count: 0,
            pd_client,
            connector,
            call_option,
        }
    }

    // Add lock
    pub(crate) async fn get_tso_client(&mut self) -> Result<TsoClient> {
        if self.primary_tso_client.is_none() {
            self.update_member().await?;
        }
        Ok(self.primary_tso_client.as_ref().unwrap().clone())
    }

    // Start a background thread to check tso service member change
    pub(crate) async fn run(
        &mut self,
        mut rpc_sender: impl Sink<(TsoRequest, WriteFlags), Error = Error> + Unpin,
    ) {
        let interval = std::time::Duration::from_secs(1);
        loop {
            std::thread::sleep(interval);
            if let Err(e) = self.update_member().await {
                error!("check tso service failed"; "err" => ?e);
            }
            match self.update_member().await {
                Ok(changed) => {
                    if changed {
                        info!("tso service member changed");
                        let _ = rpc_sender.close();
                        return;
                    }
                }
                Err(e) => {
                    error!("check tso service failed"; "err" => ?e);
                }
            }
        }
    }

    async fn get_tso_urls(&self) -> Result<Vec<String>> {
        let req = GetClusterInfoRequest::default();
        let mut resp = self
            .pd_client
            .get_cluster_info_opt(&req, self.call_option.clone())?;
        if resp.get_header().has_error() {
            return Err(box_err!(
                "failed to get cluster info: {:?}",
                resp.get_header().get_error()
            ));
        }
        let urls = resp.take_tso_urls().into_vec();
        if urls.is_empty() {
            return Err(box_err!("no tso service found"));
        }
        Ok(urls)
    }

    async fn get_tso_server(&mut self) -> Result<String> {
        if self.addrs.is_empty() || self.failure_count >= self.addrs.len() {
            self.addrs = self.get_tso_urls().await?;
            self.failure_count = 0;
            self.selected_idx = 0;
            info!("update tso server addrs, {:?}", self.addrs);
        }
        let idx = self.selected_idx;
        self.selected_idx = (self.selected_idx + 1) % self.addrs.len();
        Ok(self.addrs[idx].clone())
    }

    pub(crate) async fn update_member(&mut self) -> Result<bool> {
        let tso_server = self.get_tso_server().await?;
        // Find keyspace group by default keyspace id
        let keyspace_group = self
            .find_group_by_keyspace_id(&tso_server, self.keyspace_id)
            .await?;
        self.failure_count = 0;

        if keyspace_group.get_members().is_empty() {
            return Err(box_err!("no tso server found"));
        }

        // Update addrs
        self.addrs = keyspace_group
            .get_members()
            .iter()
            .map(|member| member.address.clone())
            .collect();

        // Find primary tso server
        let primary_addr = keyspace_group
            .get_members()
            .iter()
            .find(|member| member.is_primary)
            .map(|member| member.address.clone());
        if primary_addr.is_none() {
            return Err(box_err!("no primary tso server found"));
        }
        let primary_addr = primary_addr.unwrap();
        if primary_addr != self.primary_addr {
            self.primary_addr = primary_addr;
            info!("update primary tso server, {:?}", self.primary_addr);
            self.primary_tso_client = Some(self.connector.connect_tso(&self.primary_addr).await?);
            return Ok(true);
        }

        Ok(false)
    }

    async fn find_group_by_keyspace_id(
        &self,
        tso_addr: &str,
        keyspace_id: u32,
    ) -> Result<KeyspaceGroup> {
        let tso_client = self.connector.connect_tso(tso_addr).await?;
        let mut req = FindGroupByKeyspaceIdRequest::default();
        let header = req.mut_header();
        header.set_cluster_id(self.cluster_id);
        header.set_keyspace_id(keyspace_id);
        header.set_keyspace_group_id(0);
        req.set_keyspace_id(keyspace_id);
        let mut resp = tso_client.find_group_by_keyspace_id_opt(&req, self.call_option.clone())?;

        if resp.get_header().has_error() {
            return Err(box_err!(
                "failed to find group by keyspace id: {:?}",
                resp.get_header().get_error()
            ));
        }
        Ok(resp.take_keyspace_group())
    }
}

struct RequestGroup {
    tso_request: TsoRequest,
    requests: Vec<TimestampRequest>,
}

struct TsoRequestStream<'a> {
    cluster_id: u64,
    request_rx: &'a mut mpsc::Receiver<TimestampRequest>,
    pending_requests: Rc<RefCell<VecDeque<RequestGroup>>>,
    self_waker: Rc<AtomicWaker>,
}

impl<'a> Stream for TsoRequestStream<'a> {
    type Item = (TsoRequest, WriteFlags);

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let pending_requests = self.pending_requests.clone();
        let mut pending_requests = pending_requests.borrow_mut();

        if pending_requests.len() < MAX_PENDING_COUNT {
            let mut requests = Vec::new();
            while requests.len() < MAX_BATCH_SIZE {
                match self.request_rx.poll_recv(cx) {
                    Poll::Ready(Some(sender)) => {
                        requests.push(sender);
                    }
                    Poll::Ready(None) if requests.is_empty() => {
                        return Poll::Ready(None);
                    }
                    _ => break,
                }
            }
            if !requests.is_empty() {
                let mut req = TsoRequest::default();
                req.mut_header().cluster_id = self.cluster_id;
                req.count = requests.iter().map(|r| r.count).sum();

                let request_group = RequestGroup {
                    tso_request: req.clone(),
                    requests,
                };
                pending_requests.push_back(request_group);
                PD_PENDING_TSO_REQUEST_GAUGE.set(pending_requests.len() as i64);

                let write_flags = WriteFlags::default().buffer_hint(false);
                return Poll::Ready(Some((req, write_flags)));
            }
        }

        // Set the waker to the context, then the stream can be waked up after the
        // pending queue is no longer full.
        self.self_waker.register(cx.waker());
        Poll::Pending
    }
}

fn allocate_timestamps(
    resp: &TsoResponse,
    pending_requests: &mut VecDeque<RequestGroup>,
) -> Result<()> {
    // PD returns the timestamp with the biggest logical value. We can send back
    // timestamps whose logical value is from `logical - count + 1` to `logical`
    // using the senders in `pending`.
    let tail_ts = resp
        .timestamp
        .as_ref()
        .ok_or_else(|| -> Error { box_err!("No timestamp in TsoResponse") })?;

    let mut offset = resp.count;
    if let Some(RequestGroup {
        tso_request,
        requests,
    }) = pending_requests.pop_front()
    {
        if tso_request.count != offset {
            return Err(box_err!("PD gives unexpected number of timestamps"));
        }

        for request in requests {
            offset -= request.count;
            let physical = tail_ts.physical as u64;
            let logical = tail_ts.logical as u64 - offset as u64;
            let ts = TimeStamp::compose(physical, logical);
            let _ = request.sender.send(ts);
        }
    } else {
        return Err(box_err!("PD gives more TsoResponse than expected"));
    };
    Ok(())
}
