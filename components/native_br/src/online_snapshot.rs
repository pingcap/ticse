// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

mod batch;
pub(crate) mod spill;

use std::{
    collections::HashSet,
    future::Future,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use api_version::ApiV2;
use bytes::Buf;
use cloud_encryption::MasterKey;
use cloud_server::status_server::{
    ONLINE_SNAPSHOT_CAPABILITY_VERSION, OnlineSnapshotFileRefsResponse,
};
use futures::{StreamExt, TryFutureExt, TryStreamExt, stream};
use http::{Request, StatusCode};
use hyper::Body;
use kvengine::{
    dfs::{Dfs, FileType},
    read::ONLINE_SNAPSHOT_MEM_DATA_FORMAT_VERSION,
};
use kvenginepb::ChangeSet;
use kvproto::{
    coprocessor::DelegateResponse,
    keyspacepb::KeyspaceMeta,
    metapb::{Peer, Region, Store, StoreState},
};
use pd_client::{PdClient, pd_control::PdControl, util::get_all_stores_except_tiflash_async};
use protobuf::Message;
use security::{HttpClient, SecurityManager};
use slog_global::{debug, info, warn};
pub use spill::cleanup_online_pack_work_dirs;
use tikv::storage::mvcc::Key;
use tikv_util::{box_err, box_try, codec::bytes::decode_bytes};
use tokio::{runtime::Runtime, sync::watch, task::JoinHandle, time::Instant};
use uuid::Uuid;

use crate::{
    common::{RawRegion, TableFile, send_request_to_store},
    error::{Error, HttpRequestError, Result},
    limiter::ThroughputLimiter,
    packing::{
        PackBackupStep, PackConfig, PackedBackupMeta, ReportPackBackupStepTrait,
        materialize_online_pack,
    },
    restore::RestoreConfig,
    restore_keyspace::{
        OnlineSnapshotPlacementPlan, OnlineSnapshotShard, ReportRestoreStepTrait, RestoreDeadline,
        RestoreScheduleGuard, RestoreScheduleGuardState, RestoreStep, RestoredKeyspace,
        RetainFileFilter, check_schedule_guards, restore_captured_online_snapshots, scan_regions,
    },
};

const LEASE_RENEW_INTERVAL: Duration = Duration::from_secs(20);
// Leave headroom for transient PD latency while renewing every 20 seconds.
// This does not bound renewal fan-out; larger batches may need shared admission
// or staggered renewals. Abandoned leases also take longer to expire.
const SAFE_POINT_TTL: Duration = Duration::from_secs(150);
const SAFE_POINT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5 * 60);
const SAFE_POINT_ACQUIRE_RETRY_INTERVAL: Duration = Duration::from_secs(5);
const SAFE_POINT_CLEANUP_TIMEOUT: Duration = Duration::from_secs(10);
// Bound preparation and metadata requests independently of payload capture.
const ONLINE_SNAPSHOT_REQUEST_CONCURRENCY: usize = 32;
const SOURCE_OPERATOR_POLL_INTERVAL: Duration = Duration::from_millis(500);
const SOURCE_REGION_RETRY_INTERVAL: Duration = Duration::from_millis(200);
// Bound transport and unfinished-barrier retries inside the caller budget.
const PREPARE_STORE_RETRY_INTERVAL: Duration = Duration::from_millis(200);
const SOURCE_FILE_REFS_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const SOURCE_FILE_REFS_PHASE_TIMEOUT: Duration = Duration::from_secs(5 * 60);
const SCHEDULE_GUARD_CHECK_INTERVAL: Duration = Duration::from_secs(1);

async fn wait_while_schedule_guards_healthy<F, T, E>(
    scheduling_guards: &[RestoreScheduleGuardState],
    future: F,
) -> std::result::Result<T, E>
where
    F: Future<Output = std::result::Result<T, E>>,
    E: From<Error>,
{
    tokio::pin!(future);
    loop {
        check_schedule_guards(scheduling_guards)?;
        tokio::select! {
            result = &mut future => {
                // Record an expired lease even on failure. Preserve the operation's
                // error scope and require healthy guards for success.
                let guard_status = check_schedule_guards(scheduling_guards);
                let value = result?;
                guard_status?;
                return Ok(value);
            }
            _ = tokio::time::sleep(SCHEDULE_GUARD_CHECK_INTERVAL) => {}
        }
    }
}

/// Selects the default-group timestamp after the source GC pins are installed.
async fn select_snapshot_ts(pd: &dyn PdClient, deadline: RestoreDeadline) -> Result<u64> {
    deadline
        .run("online snapshot timestamp selection", async {
            Ok(pd.get_tso().await?.into_inner())
        })
        .await
}

/// Keep using the same RPC for a lease's acquisition retries and final check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GcSafePointReader {
    KeyspaceV2,
    ClusterV1,
}

impl GcSafePointReader {
    async fn read_initial(pd: &dyn PdClient, keyspace_id: u32) -> pd_client::Result<(Self, u64)> {
        match pd.get_gc_safe_point_v2(keyspace_id).await {
            Err(pd_client::Error::GcOnInvalidKeyspace(_)) => {
                Ok((Self::ClusterV1, pd.get_gc_safe_point().await?))
            }
            result => Ok((Self::KeyspaceV2, result?)),
        }
    }

    async fn read(self, pd: &dyn PdClient, keyspace_id: u32) -> pd_client::Result<u64> {
        match self {
            Self::KeyspaceV2 => pd.get_gc_safe_point_v2(keyspace_id).await,
            Self::ClusterV1 => pd.get_gc_safe_point().await,
        }
    }
}

struct RenewalTarget {
    safe_point: u64,
    // A pack switches to its snapshot service ID after this source validates.
    snapshot_service_id: Option<String>,
}

struct KeyspaceSafePointLease {
    pd_client: Arc<dyn PdClient>,
    keyspace_id: u32,
    service_id: String,
    reader: GcSafePointReader,
    pinned_safe_point: u64,
    // PD timestamps the TTL before applying the write. Hold the lock through
    // each write so an older renewal cannot overwrite a validated pin.
    renewal_target: Arc<tokio::sync::Mutex<RenewalTarget>>,
    healthy: Arc<AtomicBool>,
    valid_until: Arc<Mutex<Instant>>,
    stop_tx: watch::Sender<bool>,
    renew_task: JoinHandle<()>,
}

impl KeyspaceSafePointLease {
    /// Capture can retain a secondary lock until its primary Region is read.
    /// Pin the published GC boundary before selecting the snapshot timestamp.
    async fn pin_published_gc_safe_point(
        pd_client: Arc<dyn PdClient>,
        keyspace_id: u32,
        service_id: String,
    ) -> Result<Self> {
        let (reader, mut safe_point) =
            GcSafePointReader::read_initial(pd_client.as_ref(), keyspace_id).await?;
        loop {
            match Self::acquire(
                pd_client.clone(),
                keyspace_id,
                service_id.clone(),
                reader,
                safe_point,
            )
            .await
            {
                Err(Error::PdError(pd_client::Error::UnsafeServiceGcSafePoint {
                    current_minimal,
                    ..
                })) => {
                    debug!("waiting to pin published GC safe point";
                        "keyspace_id" => keyspace_id, "gc_safe_point" => safe_point,
                        "current_minimal" => ?current_minimal);
                    // PD will reject every pin below the transaction safe point it returned.
                    loop {
                        tokio::time::sleep(SAFE_POINT_ACQUIRE_RETRY_INTERVAL).await;
                        safe_point = reader.read(pd_client.as_ref(), keyspace_id).await?;
                        if safe_point >= current_minimal.into_inner() {
                            break;
                        }
                    }
                }
                result => return result,
            }
        }
    }

    async fn write_gc_pin(
        pd_client: &dyn PdClient,
        keyspace_id: u32,
        service_id: &str,
        safe_point: u64,
    ) -> pd_client::Result<()> {
        let safe_point_ts = safe_point.into();
        let current = pd_client
            .update_keyspace_service_safe_point(
                keyspace_id,
                service_id.to_owned(),
                safe_point_ts,
                SAFE_POINT_TTL,
            )
            .await?;
        if current > safe_point {
            return Err(pd_client::Error::UnsafeServiceGcSafePoint {
                requested: safe_point_ts,
                current_minimal: current.into(),
            });
        }
        Ok(())
    }

    async fn acquire(
        pd_client: Arc<dyn PdClient>,
        keyspace_id: u32,
        service_id: String,
        reader: GcSafePointReader,
        safe_point: u64,
    ) -> Result<Self> {
        let started_at = Instant::now();
        Self::write_gc_pin(pd_client.as_ref(), keyspace_id, &service_id, safe_point).await?;

        let initial_deadline = started_at + SAFE_POINT_TTL;
        if Instant::now() >= initial_deadline {
            return Err(box_err!(
                "initial online snapshot GC safe point lease exceeded its TTL"
            ));
        }
        let healthy = Arc::new(AtomicBool::new(true));
        // The request may have reached PD before its acknowledgement arrived.
        // Anchor validity at request start, and never revive an expired lease.
        let valid_until = Arc::new(Mutex::new(initial_deadline));
        let renew_valid_until = valid_until.clone();
        let renew_healthy = healthy.clone();
        let renew_pd_client = pd_client.clone();
        let renew_service_id = service_id.clone();
        let renewal_target = Arc::new(tokio::sync::Mutex::new(RenewalTarget {
            safe_point,
            snapshot_service_id: None,
        }));
        let renew_target = renewal_target.clone();
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let renew_task = tokio::spawn(async move {
            let mut renew_at = started_at + LEASE_RENEW_INTERVAL;
            loop {
                let expires_at = *renew_valid_until.lock().unwrap();
                tokio::select! {
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep_until(std::cmp::min(renew_at, expires_at)) => {
                        let Ok(target) = tokio::time::timeout_at(expires_at, renew_target.lock()).await else {
                            renew_healthy.store(false, Ordering::Release);
                            break;
                        };
                        let renewal_started_at = Instant::now();
                        if renewal_started_at >= expires_at {
                            renew_healthy.store(false, Ordering::Release);
                            break;
                        }
                        let safe_point = target.safe_point;
                        let result = tokio::time::timeout_at(
                            expires_at,
                            Self::write_gc_pin(
                                renew_pd_client.as_ref(),
                                keyspace_id,
                                target.snapshot_service_id.as_deref().unwrap_or(&renew_service_id),
                                safe_point,
                            ),
                        ).await;
                        let mut valid_until = renew_valid_until.lock().unwrap();
                        // Serialize with health checks so neither a late success
                        // nor an unchecked lease gap can restore validity.
                        if Instant::now() >= *valid_until
                            || !renew_healthy.load(Ordering::Acquire)
                        {
                            renew_healthy.store(false, Ordering::Release);
                            break;
                        }
                        match result {
                            Ok(Ok(())) => {
                                *valid_until = renewal_started_at + SAFE_POINT_TTL;
                                renew_at = renewal_started_at + LEASE_RENEW_INTERVAL;
                            }
                            Ok(Err(err)) => {
                                warn!(
                                    "failed to renew online snapshot GC safe point";
                                    "keyspace_id" => keyspace_id,
                                    "safe_point" => safe_point,
                                    "err" => ?err,
                                );
                                if matches!(err, pd_client::Error::UnsafeServiceGcSafePoint { .. }) {
                                    renew_healthy.store(false, Ordering::Release);
                                    break;
                                }
                                // A failed RPC does not revoke the previously
                                // acknowledged lease or extend its deadline.
                                renew_at = Instant::now() + LEASE_RENEW_INTERVAL;
                            }
                            Err(_) => {
                                renew_healthy.store(false, Ordering::Release);
                                break;
                            }
                        }
                    }
                }
            }
        });
        #[cfg(feature = "failpoints")]
        fail::fail_point!("online_snapshot_after_gc_pin");
        Ok(Self {
            pd_client,
            keyspace_id,
            service_id,
            reader,
            pinned_safe_point: safe_point,
            renewal_target,
            healthy,
            valid_until,
            stop_tx,
            renew_task,
        })
    }

    /// Check the acquired pin against the common TSO selected after
    /// acquisition.
    fn check_capture_ts(&self, snapshot_ts: u64) -> Result<()> {
        self.check_healthy()?;
        let pinned = self.pinned_safe_point;
        if pinned > snapshot_ts {
            return Err(Error::TsError(pinned, snapshot_ts));
        }
        Ok(())
    }

    /// Validate the original pin before promoting the renewal target.
    async fn finish_capture(
        &self,
        snapshot_ts: u64,
        snapshot_service_id: Option<&str>,
        deadline: RestoreDeadline,
    ) -> Result<()> {
        let published = deadline
            .run(
                "online snapshot GC safe point validation",
                self.reader
                    .read(self.pd_client.as_ref(), self.keyspace_id)
                    .err_into(),
            )
            .await?;
        let pinned = self.pinned_safe_point;
        if published > pinned {
            return Err(box_err!(
                "GC advanced during capture of keyspace {}: pinned {}, GC {}",
                self.keyspace_id,
                pinned,
                published
            ));
        }
        // The published point can lag the transaction safe point. Resubmit
        // the original pin to detect progress before promoting the target.
        deadline
            .run("online snapshot GC pin validation", async {
                let mut target = self.renewal_target.lock().await;
                self.check_healthy()?;
                Self::write_gc_pin(
                    self.pd_client.as_ref(),
                    self.keyspace_id,
                    &self.service_id,
                    pinned,
                )
                .await?;
                self.check_healthy()?;
                *target = RenewalTarget {
                    safe_point: snapshot_ts,
                    snapshot_service_id: snapshot_service_id.map(str::to_owned),
                };
                Ok(())
            })
            .await
    }

    fn check_healthy(&self) -> Result<()> {
        let valid_until = self.valid_until.lock().unwrap();
        if Instant::now() >= *valid_until {
            self.healthy.store(false, Ordering::Release);
        }
        if self.healthy.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(box_err!(
                "online snapshot GC safe point lease is no longer valid"
            ))
        }
    }

    async fn close(self) {
        Self::close_all(vec![self]).await;
    }

    /// Stops this source's renewer. Batch cleanup removes shared service IDs
    /// after every source finishes.
    fn stop_renewing(&self) {
        self.healthy.store(false, Ordering::Release);
        let _ = self.stop_tx.send(true);
        // A stop notification cannot interrupt the PD retry future currently
        // awaited inside the renewal branch. Cancel it before joining.
        self.renew_task.abort();
    }

    /// Stops all renewers before best-effort removal. One shared budget bounds
    /// cleanup across the batch; unremoved safepoints expire through their TTL.
    async fn close_all(mut leases: Vec<Self>) {
        let deadline = tokio::time::Instant::now() + SAFE_POINT_CLEANUP_TIMEOUT;
        for lease in &leases {
            lease.stop_renewing();
        }
        for lease in &mut leases {
            let _ = (&mut lease.renew_task).await;
        }
        let removals = stream::iter(leases)
            .map(|lease| async move {
                let snapshot_id = lease.renewal_target.lock().await.snapshot_service_id.take();
                for service_id in std::iter::once(lease.service_id).chain(snapshot_id) {
                    if let Err(err) = lease
                        .pd_client
                        .remove_keyspace_service_safe_point(lease.keyspace_id, service_id)
                        .await
                    {
                        warn!(
                            "failed to remove online snapshot GC safe point";
                            "keyspace_id" => lease.keyspace_id,
                            "err" => ?err,
                        );
                    }
                }
            })
            .buffer_unordered(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY)
            .for_each(|()| async {});
        if tokio::time::timeout_at(deadline, removals).await.is_err() {
            warn!("online snapshot GC safe point cleanup timed out; remaining leases will expire");
        }
    }
}

fn prepare_store_error_is_retryable(err: &Error) -> bool {
    match err {
        // The Store may have prepared successfully before the connection failed.
        // Retrying the same branch_ts is idempotent.
        Error::HttpRequestError(_) => true,
        // REQUEST_TIMEOUT means backup_ts was installed but the apply wait did
        // not finish. Repeating the wait is idempotent. Gateway and throttling
        // statuses are transient. A disabled backup-ts check and bad requests
        // stay terminal.
        Error::HttpError(status, _) => matches!(
            *status,
            StatusCode::REQUEST_TIMEOUT
                | StatusCode::TOO_MANY_REQUESTS
                | StatusCode::BAD_GATEWAY
                | StatusCode::SERVICE_UNAVAILABLE
                | StatusCode::GATEWAY_TIMEOUT
        ),
        _ => false,
    }
}

/// Installs the Store backup-ts barrier for `branch_ts`.
///
/// Transport failures and a barrier wait that has not finished are retried
/// until `timeout`, which covers requests, response bodies, and retry delays.
/// The Store publishes `prepared_ts` after installing the barrier; callers
/// proceed only after receiving a successful response.
async fn prepare_store(
    security_manager: &SecurityManager,
    client: &HttpClient,
    store: &Store,
    branch_ts: u64,
    timeout: Duration,
) -> Result<()> {
    let deadline = Instant::now() + timeout;
    // Store wait parameters are integral seconds in 1..=600. Keep the original
    // client budget, including subsecond deadlines, independent of that range.
    let wait_timeout_secs = timeout.as_secs().clamp(1, 600);
    let uri = box_try!(security_manager.build_uri(format!(
        "{}/kvengine/online-snapshot/prepare?branch_ts={}&wait_timeout_secs={}",
        store.get_status_address(),
        branch_ts,
        wait_timeout_secs,
    )));
    tokio::time::timeout_at(deadline, async {
        loop {
            let request = Request::post(uri.clone()).body(Body::empty()).unwrap();
            match send_request_to_store(request, store, client, timeout).await {
                Ok(_) => return Ok(()),
                Err(err) if prepare_store_error_is_retryable(&err) => {
                    debug!(
                        "retry online snapshot Store preparation";
                        "store_id" => store.get_id(),
                        "branch_ts" => branch_ts,
                        "err" => ?err,
                    );
                    tokio::time::sleep(PREPARE_STORE_RETRY_INTERVAL).await;
                }
                Err(err) => return Err(err),
            }
        }
    })
    .await
    .map_err(|_| {
        HttpRequestError::Timeout(
            format!("prepare online snapshot on Store {}", store.get_id()),
            timeout,
        )
    })?
}

/// Protects online packed captures with a cluster-wide commit barrier.
/// Followers must be prepared too: they can become leaders after another Region
/// was captured. Membership is checked after the last capture, before accepting
/// any result. Late preparation of a newly joined Store cannot repair an
/// earlier capture.
struct OnlineSnapshotBarrier {
    store_ids: HashSet<u64>,
    prepared_store_ids: HashSet<u64>,
}

impl OnlineSnapshotBarrier {
    async fn prepare(
        pd_client: &dyn PdClient,
        security_manager: &SecurityManager,
        client: &HttpClient,
        branch_ts: u64,
        timeout: Duration,
        deadline: RestoreDeadline,
    ) -> Result<Self> {
        let stores = deadline
            .run("online snapshot barrier Store discovery", async {
                Ok(get_all_stores_except_tiflash_async(pd_client, false).await?)
            })
            .await?;
        let store_ids = stores.iter().map(Store::get_id).collect();
        let prepared_store_ids = stream::iter(
            stores
                .into_iter()
                .filter(|store| store.get_state() != StoreState::Tombstone),
        )
        .map(|store| async move {
            deadline
                .run(
                    "online snapshot Store barrier",
                    prepare_store(
                        security_manager,
                        client,
                        &store,
                        branch_ts,
                        deadline.cap_timeout(timeout, "online snapshot Store barrier")?,
                    ),
                )
                .await?;
            Ok::<_, Error>(store.get_id())
        })
        .buffer_unordered(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY)
        .try_collect::<HashSet<_>>()
        .await?;
        if prepared_store_ids.is_empty() {
            return Err(box_err!("online snapshot barrier has no active Stores"));
        }
        Ok(Self {
            store_ids,
            prepared_store_ids,
        })
    }

    async fn validate(&self, pd_client: &dyn PdClient, deadline: RestoreDeadline) -> Result<()> {
        // Include tombstones so a Store that joined and left during capture is
        // still detected. Store IDs are never reused within a cluster.
        let stores = deadline
            .run("online snapshot barrier Store validation", async {
                Ok(get_all_stores_except_tiflash_async(pd_client, false).await?)
            })
            .await?;
        let store_ids = stores.iter().map(Store::get_id).collect::<HashSet<_>>();
        // Historical tombstones may be deleted by PD without changing the
        // barrier. Require every prepared Store to remain present, and reject
        // every new ID, including Stores that joined and became tombstones.
        if !self.prepared_store_ids.is_subset(&store_ids) || !store_ids.is_subset(&self.store_ids) {
            return Err(box_err!(
                "Store membership changed during online snapshot capture; retry the entire attempt"
            ));
        }
        Ok(())
    }
}

async fn scan_source_regions(
    pd_client: &dyn PdClient,
    keyspace_id: u32,
) -> Result<Vec<(Region, Peer)>> {
    let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
    let scanned_regions = scan_regions(pd_client, &start, &end).await?;
    if scanned_regions.is_empty() {
        return Err(Error::BackupEmptyForKeyspace(keyspace_id));
    }
    let mut region_ids = HashSet::with_capacity(scanned_regions.len());
    scanned_regions
        .into_iter()
        .map(|mut scanned_region| {
            let region = scanned_region.take_region();
            let leader = scanned_region.take_leader();
            if !region_ids.insert(region.get_id()) {
                return Err(box_err!(
                    "source Region {} appeared more than once while scanning keyspace {}",
                    region.get_id(),
                    keyspace_id
                ));
            }
            if leader.get_id() == 0 {
                return Err(box_err!("source Region {} has no leader", region.get_id()));
            }
            Ok((region, leader))
        })
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SourceRegionVersion<K = Vec<u8>> {
    id: u64,
    version: u64,
    start_key: K,
    end_key: K,
}

impl From<&Region> for SourceRegionVersion {
    fn from(region: &Region) -> Self {
        Self {
            id: region.get_id(),
            version: region.get_region_epoch().get_version(),
            start_key: region.get_start_key().to_vec(),
            end_key: region.get_end_key().to_vec(),
        }
    }
}

impl From<Region> for SourceRegionVersion {
    fn from(mut region: Region) -> Self {
        Self {
            id: region.get_id(),
            version: region.get_region_epoch().get_version(),
            start_key: region.take_start_key(),
            end_key: region.take_end_key(),
        }
    }
}

/// A transient topology view that borrows the captured Region's boundary keys.
type SourceRegionVersionRef<'a> = SourceRegionVersion<&'a [u8]>;

impl<K: AsRef<[u8]>> SourceRegionVersion<K> {
    fn as_view(&self) -> SourceRegionVersionRef<'_> {
        SourceRegionVersionRef {
            id: self.id,
            version: self.version,
            start_key: self.start_key.as_ref(),
            end_key: self.end_key.as_ref(),
        }
    }
}

impl<'a> From<&'a Region> for SourceRegionVersionRef<'a> {
    fn from(region: &'a Region) -> Self {
        Self {
            id: region.get_id(),
            version: region.get_region_epoch().get_version(),
            start_key: region.get_start_key(),
            end_key: region.get_end_key(),
        }
    }
}

fn source_region_versions(regions: &[(Region, Peer)]) -> Vec<SourceRegionVersion> {
    regions
        .iter()
        .map(|(region, _)| SourceRegionVersion::from(region))
        .collect()
}

fn invalid_source_region_version_transition(detail: impl std::fmt::Display) -> Error {
    box_err!(
        "source Region version did not follow a split-only transition during online snapshot; RestoreShard or a merge was observed: {}",
        detail
    )
}

fn validate_source_region_descendants<K: AsRef<[u8]>>(
    parent: SourceRegionVersionRef<'_>,
    descendants: &[SourceRegionVersion<K>],
) -> Result<()> {
    match descendants {
        [] => Err(invalid_source_region_version_transition(format!(
            "Region {}:{} has no descendants",
            parent.id, parent.version
        ))),
        [region] if region.as_view() == parent => Ok(()),
        [region] => Err(invalid_source_region_version_transition(format!(
            "expected Region {}:{} [{}, {}), got Region {}:{} [{}, {})",
            parent.id,
            parent.version,
            log_wrappers::hex_encode_upper(parent.start_key),
            log_wrappers::hex_encode_upper(parent.end_key),
            region.id,
            region.version,
            log_wrappers::hex_encode_upper(region.start_key.as_ref()),
            log_wrappers::hex_encode_upper(region.end_key.as_ref()),
        ))),
        [first, .., last]
            if first.start_key.as_ref() != parent.start_key
                || last.end_key.as_ref() != parent.end_key =>
        {
            Err(invalid_source_region_version_transition(format!(
                "Region {}:{} boundary [{}, {}) was not preserved",
                parent.id,
                parent.version,
                log_wrappers::hex_encode_upper(parent.start_key),
                log_wrappers::hex_encode_upper(parent.end_key),
            )))
        }
        [_, .., last] => {
            // RFStore batch split creates N-1 new Regions, increments every
            // resulting Region version by N-1, and keeps the parent Region ID
            // on the rightmost derived Region.
            let split_increment = u64::try_from(descendants.len() - 1).map_err(|_| {
                invalid_source_region_version_transition("split child count overflowed u64")
            })?;
            let expected_version =
                parent.version.checked_add(split_increment).ok_or_else(|| {
                    invalid_source_region_version_transition("split Region version overflowed u64")
                })?;
            if last.id != parent.id {
                return Err(invalid_source_region_version_transition(format!(
                    "Region {} was not the rightmost derived Region after split",
                    parent.id
                )));
            }
            if let Some(descendant) = descendants
                .iter()
                .find(|region| region.version != expected_version)
            {
                return Err(invalid_source_region_version_transition(format!(
                    "Region {}:{} split into {} Regions, so child Region {} expected version {}, got {}",
                    parent.id,
                    parent.version,
                    descendants.len(),
                    descendant.id,
                    expected_version,
                    descendant.version
                )));
            }
            Ok(())
        }
    }
}

/// Both topologies must be ordered, contiguous keyspace covers with unique
/// Region IDs, obtained from PD scans or validated capture responses.
/// Boundary keys may be owned or borrowed without conversion allocations.
fn validate_source_region_version_transition<K: AsRef<[u8]>>(
    baseline: &[SourceRegionVersion],
    observed: &[SourceRegionVersion<K>],
) -> Result<()> {
    if baseline.len() == observed.len()
        && baseline
            .iter()
            .zip(observed)
            .all(|(parent, region)| parent.as_view() == region.as_view())
    {
        return Ok(());
    }
    let mut remaining = observed;
    for parent in baseline {
        let Some(last_descendant) = remaining
            .iter()
            .position(|region| region.end_key.as_ref() >= parent.end_key.as_slice())
        else {
            return Err(invalid_source_region_version_transition(format!(
                "Region {}:{} descendants do not cover its range",
                parent.id, parent.version
            )));
        };
        let (descendants, rest) = remaining.split_at(last_descendant + 1);
        validate_source_region_descendants(parent.as_view(), descendants)?;
        remaining = rest;
    }

    if !remaining.is_empty() {
        return Err(invalid_source_region_version_transition(format!(
            "{} source Regions remain outside the baseline topology",
            remaining.len()
        )));
    }
    Ok(())
}

async fn scan_source_regions_after_operator_drain(
    pd_client: &dyn PdClient,
    pd_control: &PdControl,
    keyspace_id: u32,
    scheduling_guard: &RestoreScheduleGuardState,
    deadline: RestoreDeadline,
    operator_wait_timeout: Duration,
) -> Result<Vec<(Region, Peer)>> {
    deadline.remaining("source operator discovery")?;
    scheduling_guard.check_healthy()?;
    // Read the operator list before scanning Regions. Once schedule=deny is
    // installed, no new automatic move or merge operator should enter this
    // keyspace, so only this snapshot can overlap the following Region scan.
    let operators = pd_control.get_operators().await?;
    scheduling_guard.check_healthy()?;
    let regions = scan_source_regions(pd_client, keyspace_id).await?;
    let source_region_ids: HashSet<_> = regions.iter().map(|(region, _)| region.get_id()).collect();
    let active_count = operators
        .iter()
        .filter(|operator| source_region_ids.contains(&operator.region_id))
        .count();
    if active_count == 0 {
        return Ok(regions);
    }

    info!(
        "waiting for active source Region operators";
        "source_keyspace_id" => keyspace_id,
        "operators" => active_count,
    );
    let drain = async {
        loop {
            deadline.remaining("source operator drain")?;
            scheduling_guard.check_healthy()?;
            let has_active_operator = pd_control
                .get_operators()
                .await?
                .iter()
                .any(|operator| source_region_ids.contains(&operator.region_id));
            if !has_active_operator {
                return Ok(());
            }
            tokio::time::sleep(SOURCE_OPERATOR_POLL_INTERVAL).await;
        }
    };
    let drain_deadline = deadline.capped(operator_wait_timeout)?;
    drain_deadline.run("source operator drain", drain).await?;

    deadline.remaining("source Region rescan after operator drain")?;
    scheduling_guard.check_healthy()?;
    let rescanned_regions = scan_source_regions(pd_client, keyspace_id).await?;
    info!(
        "rescanned source Regions after active operators finished";
        "source_keyspace_id" => keyspace_id,
        "previous_regions" => regions.len(),
        "current_regions" => rescanned_regions.len(),
    );
    Ok(rescanned_regions)
}

async fn ensure_source_region_boundaries(
    pd_client: &dyn PdClient,
    keyspace_id: u32,
    timeout: Duration,
) -> Result<()> {
    let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
    let encoded_start = Key::from_raw(&start).into_encoded();
    let encoded_end = Key::from_raw(&end).into_encoded();
    let mut split_keys = Vec::with_capacity(2);
    for key in [&encoded_start, &encoded_end] {
        let region = pd_client.get_region_async(key).await?;
        if region.get_start_key() != key.as_slice() {
            split_keys.push(key.clone());
        }
    }
    if !split_keys.is_empty() {
        pd_client
            .split_regions_with_retry(split_keys, timeout)
            .await?;
    }
    Ok(())
}

async fn capture_region(
    pd_client: Arc<dyn PdClient>,
    prepared_stores: Arc<tokio::sync::Mutex<HashSet<u64>>>,
    security_manager: &SecurityManager,
    client: &HttpClient,
    mut region: Region,
    mut leader: Peer,
    branch_ts: u64,
    timeout: Duration,
    max_retry: usize,
    scheduling_guards: &[RestoreScheduleGuardState],
    deadline: RestoreDeadline,
) -> Result<OnlineSnapshotShard> {
    let expected_region_id = region.get_id();
    let expected_region_ver = region.get_region_epoch().get_version();
    let mut last_error = None;

    for _ in 0..max_retry.max(1) {
        deadline.remaining("source Region capture")?;
        check_schedule_guards(scheduling_guards)?;
        if region.get_id() != expected_region_id
            || region.get_region_epoch().get_version() != expected_region_ver
        {
            return Err(Error::SourceRegionEpochChanged(expected_region_id));
        }
        let store = pd_client.get_store_async(leader.get_store_id()).await?;
        check_schedule_guards(scheduling_guards)?;
        if !prepared_stores.lock().await.contains(&store.get_id()) {
            // Leader transfer to a previously unseen Store is rare. Serialize
            // this slow path so the Store-wide backup-ts barrier runs once.
            let mut prepared = prepared_stores.lock().await;
            if !prepared.contains(&store.get_id()) {
                wait_while_schedule_guards_healthy(
                    scheduling_guards,
                    prepare_store(
                        security_manager,
                        client,
                        &store,
                        branch_ts,
                        deadline.cap_timeout(timeout, "source Store prepare")?,
                    ),
                )
                .await?;
                prepared.insert(store.get_id());
            }
        }

        let uri = box_try!(security_manager.build_uri(format!(
            "{}/kvengine/online-snapshot/capture/{}?shard_ver={}&branch_ts={}",
            store.get_status_address(),
            region.get_id(),
            region.get_region_epoch().get_version(),
            branch_ts,
        )));
        let request = Request::get(uri).body(Body::empty()).unwrap();
        let request_timeout = deadline.cap_timeout(timeout, "source Region capture")?;
        check_schedule_guards(scheduling_guards)?;
        let capture_result = wait_while_schedule_guards_healthy(
            scheduling_guards,
            send_request_to_store(request, &store, client, request_timeout),
        )
        .await;
        match capture_result {
            Ok((_, body)) => {
                let mut response = DelegateResponse::default();
                box_try!(response.merge_from_bytes(&body));
                if response.has_region_error() {
                    let region_error = response.get_region_error();
                    if region_error.has_epoch_not_match() {
                        return Err(Error::SourceRegionEpochChanged(expected_region_id));
                    }
                    last_error = Some(box_err!(
                        "source Region {} leader changed: {:?}",
                        expected_region_id,
                        region_error
                    ));
                } else if !response.get_other_error().is_empty() {
                    return Err(box_err!(
                        "source Region {} capture failed: {}",
                        expected_region_id,
                        response.get_other_error()
                    ));
                } else if response.has_locked() {
                    return Err(box_err!(
                        "online snapshot capture unexpectedly rejected a lock in Region {}",
                        expected_region_id
                    ));
                } else {
                    let (change_set, mem_table_data) =
                        decode_captured_snapshot(response, &region, leader.get_store_id())?;
                    #[cfg(feature = "failpoints")]
                    fail::fail_point!("online_snapshot_after_region_capture");
                    return Ok(OnlineSnapshotShard {
                        region,
                        leader,
                        change_set,
                        mem_table_data,
                    });
                }
            }
            Err(err) => {
                last_error = Some(err);
            }
        }

        check_schedule_guards(scheduling_guards)?;
        let Some((new_region, new_leader)) = pd_client
            .get_region_leader_by_id(expected_region_id)
            .await?
        else {
            return Err(Error::SourceRegionEpochChanged(expected_region_id));
        };
        check_schedule_guards(scheduling_guards)?;
        region = new_region;
        leader = new_leader;
        tokio::time::sleep(SOURCE_REGION_RETRY_INTERVAL).await;
    }

    Err(last_error.unwrap_or_else(|| {
        box_err!(
            "source Region {} capture exhausted retries",
            expected_region_id
        )
    }))
}

fn decode_captured_snapshot(
    mut response: DelegateResponse,
    region: &Region,
    store_id: u64,
) -> Result<(ChangeSet, Vec<u8>)> {
    let mem_table_data = response.take_mem_table_data();
    if mem_table_data.len() < std::mem::size_of::<u32>()
        || mem_table_data.as_slice().get_u32_le() != ONLINE_SNAPSHOT_MEM_DATA_FORMAT_VERSION
    {
        return Err(box_err!(
            "Store {} does not support full-CF online snapshot encoding",
            store_id
        ));
    }
    let mut change_set = ChangeSet::default();
    box_try!(change_set.merge_from_bytes(response.get_snapshot()));
    if !change_set.has_snapshot()
        || change_set.get_shard_id() != region.get_id()
        || change_set.get_shard_ver() != region.get_region_epoch().get_version()
        || response.get_mem_table_sequence() != change_set.get_snapshot().get_data_sequence()
    {
        return Err(box_err!(
            "online snapshot response does not match Region {}:{}",
            region.get_id(),
            region.get_region_epoch().get_version()
        ));
    }
    let (raw_start, raw_end) =
        decode_source_region_range(region.get_start_key(), region.get_end_key())?;
    if change_set.get_snapshot().get_outer_start() != raw_start
        || change_set.get_snapshot().get_outer_end() != raw_end
    {
        return Err(box_err!(
            "online snapshot range does not match source Region {}",
            region.get_id()
        ));
    }
    Ok((change_set, mem_table_data))
}

/// Decodes only the bounds needed for PD scans and payload validation, without
/// cloning Region epochs or peer lists.
fn decode_source_region_range(mut start: &[u8], mut end: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
    let start = if start.is_empty() {
        Vec::new()
    } else {
        box_try!(decode_bytes(&mut start, false))
    };
    let end = if end.is_empty() {
        kvengine::GLOBAL_SHARD_END_KEY.to_vec()
    } else {
        box_try!(decode_bytes(&mut end, false))
    };
    Ok((start, end))
}

fn has_same_source_region_layout(previous: &[(Region, Peer)], current: &[(Region, Peer)]) -> bool {
    previous.len() == current.len()
        && previous
            .iter()
            .zip(current)
            .all(|((previous, _), (current, _))| {
                previous.get_id() == current.get_id()
                    && previous.get_start_key() == current.get_start_key()
                    && previous.get_end_key() == current.get_end_key()
            })
}

#[allow(clippy::too_many_arguments)]
async fn capture_source_regions_allowing_splits(
    pd_client: Arc<dyn PdClient>,
    prepared_stores: Arc<tokio::sync::Mutex<HashSet<u64>>>,
    security_manager: &SecurityManager,
    client: &HttpClient,
    source_keyspace_id: u32,
    mut regions: Vec<(Region, Peer)>,
    branch_ts: u64,
    timeout: Duration,
    max_retry: usize,
    capture_concurrency: usize,
    scheduling_guards: &[RestoreScheduleGuardState],
    deadline: RestoreDeadline,
) -> Result<Vec<OnlineSnapshotShard>> {
    loop {
        check_schedule_guards(scheduling_guards)?;
        deadline.remaining("online snapshot capture")?;
        let previous_regions = regions.clone();
        let results = stream::iter(regions)
            .map(|(region, leader)| {
                capture_region(
                    pd_client.clone(),
                    prepared_stores.clone(),
                    security_manager,
                    client,
                    region,
                    leader,
                    branch_ts,
                    timeout,
                    max_retry,
                    scheduling_guards,
                    deadline,
                )
            })
            .buffer_unordered(capture_concurrency)
            .collect::<Vec<_>>()
            .await;

        let mut captured = Vec::with_capacity(results.len());
        let mut epoch_changed = false;
        let mut first_error = None;
        for result in results {
            match result {
                Ok(snapshot) => captured.push(snapshot),
                Err(Error::SourceRegionEpochChanged(_)) => epoch_changed = true,
                Err(err) if first_error.is_none() => first_error = Some(err),
                Err(_) => {}
            }
        }
        if !epoch_changed {
            return first_error.map_or_else(|| Ok(captured), Err);
        }

        check_schedule_guards(scheduling_guards)?;
        let current_regions = wait_while_schedule_guards_healthy(
            scheduling_guards,
            scan_source_regions(pd_client.as_ref(), source_keyspace_id),
        )
        .await?;
        if has_same_source_region_layout(&previous_regions, &current_regions) {
            info!(
                "source Region version changed during online snapshot capture; recapture before post-validation";
                "source_regions" => current_regions.len(),
                "branch_ts" => branch_ts,
            );
        } else {
            validate_source_region_version_transition(
                &source_region_versions(&previous_regions),
                &source_region_versions(&current_regions),
            )?;
            info!(
                "source Regions split during online snapshot capture; recapture descendants";
                "previous_regions" => previous_regions.len(),
                "current_regions" => current_regions.len(),
                "branch_ts" => branch_ts,
            );
        }
        tokio::time::sleep(SOURCE_REGION_RETRY_INTERVAL).await;
        regions = current_regions;
    }
}

async fn prepare_current_leader_stores(
    pd_client: Arc<dyn PdClient>,
    security_manager: &SecurityManager,
    client: &HttpClient,
    regions: &[(Region, Peer)],
    branch_ts: u64,
    timeout: Duration,
    scheduling_guards: &[RestoreScheduleGuardState],
    deadline: RestoreDeadline,
) -> Result<HashSet<u64>> {
    let store_ids = regions
        .iter()
        .map(|(_, leader)| leader.get_store_id())
        .collect::<HashSet<_>>();
    let prepared = stream::iter(store_ids)
        .map(|store_id| {
            let pd_client = pd_client.clone();
            async move {
                check_schedule_guards(scheduling_guards)?;
                let store = pd_client.get_store_async(store_id).await?;
                check_schedule_guards(scheduling_guards)?;
                wait_while_schedule_guards_healthy(
                    scheduling_guards,
                    prepare_store(
                        security_manager,
                        client,
                        &store,
                        branch_ts,
                        deadline.cap_timeout(timeout, "source Store prepare")?,
                    ),
                )
                .await?;
                Ok::<_, Error>(store_id)
            }
        })
        .buffer_unordered(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;
    Ok(prepared.into_iter().collect())
}

struct SourceFileRefsFilter<'a> {
    pd_client: Arc<dyn PdClient>,
    safe_point: &'a KeyspaceSafePointLease,
    initial_source_versions: &'a [SourceRegionVersion],
    security_manager: Arc<SecurityManager>,
    client: HttpClient,
    runtime: &'a Runtime,
    source_keyspace_id: u32,
    timeout: Duration,
    max_retry: usize,
    deadline: RestoreDeadline,
}

impl SourceFileRefsFilter<'_> {
    async fn fetch_region_file_refs(
        &self,
        mut region: Region,
        mut leader: Peer,
        deadline: RestoreDeadline,
    ) -> Result<Vec<(FileType, u64)>> {
        let expected_region_id = region.get_id();
        let expected_region_ver = region.get_region_epoch().get_version();
        let mut last_error = None;

        for _ in 0..self.max_retry.max(1) {
            deadline.remaining("source file_refs dump")?;
            let store = self
                .pd_client
                .get_store_async(leader.get_store_id())
                .await?;
            let uri = box_try!(self.security_manager.build_uri(format!(
                "{}/kvengine/online-snapshot/file-refs/{}?shard_ver={}",
                store.get_status_address(),
                region.get_id(),
                region.get_region_epoch().get_version(),
            )));
            let request = Request::get(uri).body(Body::empty()).unwrap();
            fail::fail_point!("online_snapshot_source_file_refs_request", |_| {
                Err(box_err!("injected source file_refs request failure"))
            });
            let request_timeout = deadline.cap_timeout(self.timeout, "source file_refs dump")?;
            match tokio::time::timeout(
                request_timeout,
                send_request_to_store(request, &store, &self.client, request_timeout),
            )
            .await
            {
                Ok(Ok((_, body))) => {
                    match serde_json::from_slice::<OnlineSnapshotFileRefsResponse>(&body) {
                        Ok(response) => {
                            let raw_region = RawRegion::from(region.clone());
                            if response.version != ONLINE_SNAPSHOT_CAPABILITY_VERSION
                                || response.store_id != store.get_id()
                                || response.shard_id != region.get_id()
                                || response.shard_ver != region.get_region_epoch().get_version()
                                || response.outer_start != raw_region.raw_start
                                || response.outer_end != raw_region.raw_end
                            {
                                return Err(box_err!(
                                    "invalid file_refs response for source Region {}:{} from Store {}",
                                    region.get_id(),
                                    region.get_region_epoch().get_version(),
                                    store.get_id()
                                ));
                            }
                            return response
                                .files
                                .into_iter()
                                .map(|file| {
                                    FileType::from_u8(file.file_type)
                                        .map(|file_type| (file_type, file.file_id))
                                        .ok_or_else(|| {
                                            box_err!(
                                                "source Region {} returned unknown file type {}",
                                                region.get_id(),
                                                file.file_type
                                            )
                                        })
                                })
                                .collect();
                        }
                        Err(json_err) => {
                            let mut delegate = DelegateResponse::default();
                            if delegate.merge_from_bytes(&body).is_ok()
                                && delegate.has_region_error()
                                && delegate.get_region_error().has_epoch_not_match()
                            {
                                return Err(Error::SourceRegionEpochChanged(expected_region_id));
                            }
                            last_error = Some(box_err!(
                                "source Region {} returned an invalid file_refs response: {}",
                                expected_region_id,
                                json_err
                            ));
                        }
                    }
                }
                Ok(Err(err)) => last_error = Some(err),
                Err(_) => {
                    last_error = Some(box_err!(
                        "source Region {} file_refs request timed out after {:?}",
                        expected_region_id,
                        request_timeout
                    ));
                }
            }

            let Some((new_region, new_leader)) = self
                .pd_client
                .get_region_leader_by_id(expected_region_id)
                .await?
            else {
                return Err(box_err!(
                    "source Region {} disappeared during file_refs dump",
                    expected_region_id
                ));
            };
            if new_region.get_region_epoch().get_version() != expected_region_ver {
                return Err(Error::SourceRegionEpochChanged(expected_region_id));
            }
            if new_region.get_start_key() != region.get_start_key()
                || new_region.get_end_key() != region.get_end_key()
            {
                return Err(Error::SourceRegionEpochChanged(expected_region_id));
            }
            region = new_region;
            leader = new_leader;
            tokio::time::sleep(SOURCE_REGION_RETRY_INTERVAL).await;
        }

        Err(last_error.unwrap_or_else(|| {
            box_err!(
                "source Region {} file_refs dump exhausted retries",
                expected_region_id
            )
        }))
    }

    async fn collect_source_file_refs(&self) -> Result<HashSet<(FileType, u64)>> {
        let deadline = self.deadline.capped(SOURCE_FILE_REFS_PHASE_TIMEOUT)?;
        deadline.remaining("source file_refs dump")?;
        self.safe_point.check_healthy()?;
        let mut last_epoch_error = None;
        for _ in 0..self.max_retry.max(1) {
            let regions =
                scan_source_regions(self.pd_client.as_ref(), self.source_keyspace_id).await?;
            let scanned_versions = source_region_versions(&regions);
            let responses = stream::iter(regions)
                .map(|(region, leader)| self.fetch_region_file_refs(region, leader, deadline))
                .buffer_unordered(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY)
                .try_collect::<Vec<_>>()
                .await;
            let responses = match responses {
                Ok(responses) => responses,
                Err(err @ Error::SourceRegionEpochChanged(_)) => {
                    last_epoch_error = Some(err);
                    tokio::time::sleep(SOURCE_REGION_RETRY_INTERVAL).await;
                    continue;
                }
                Err(err) => return Err(err),
            };
            let mut files = HashSet::new();
            for response_files in responses {
                files.extend(response_files);
            }
            self.safe_point.check_healthy()?;
            deadline.remaining("source file_refs dump completion")?;
            validate_source_region_version_transition(
                self.initial_source_versions,
                &scanned_versions,
            )?;
            deadline.remaining("source Region version validation completion")?;
            return Ok(files);
        }
        Err(last_epoch_error
            .unwrap_or_else(|| box_err!("source file_refs dump exhausted topology retries")))
    }
}

fn select_files_to_retain(
    target_files: Vec<TableFile>,
    source_files: &HashSet<(FileType, u64)>,
) -> Vec<TableFile> {
    let mut unique_target_files = HashSet::with_capacity(target_files.len());
    target_files
        .into_iter()
        .filter(|file| unique_target_files.insert((file.ftype, file.id)))
        .filter(|file| !source_files.contains(&(file.ftype, file.id)))
        .collect()
}

impl RetainFileFilter for SourceFileRefsFilter<'_> {
    fn filter_files(&self, target_files: Vec<TableFile>) -> Result<Vec<TableFile>> {
        self.deadline.remaining("selective file retention")?;
        let source_files = self.runtime.block_on(self.collect_source_file_refs())?;
        let target_count = target_files.len();
        let files = select_files_to_retain(target_files, &source_files);
        info!(
            "computed online snapshot selective retain set";
            "source_keyspace_id" => self.source_keyspace_id,
            "target_file_refs" => target_count,
            "source_file_refs" => source_files.len(),
            "retain_file_refs" => files.len(),
        );
        Ok(files)
    }
}

fn validate_online_snapshot_concurrency(phase: &str, concurrency: usize) -> Result<usize> {
    if concurrency == 0 {
        return Err(box_err!(
            "online snapshot {} concurrency must be greater than 0",
            phase
        ));
    }
    Ok(concurrency)
}

struct PreparedOnlinePackSource {
    keyspace: KeyspaceMeta,
    regions: Vec<(Region, Peer)>,
    initial_versions: Vec<SourceRegionVersion>,
    scheduling_guard: RestoreScheduleGuard,
}

/// Reserve half the remaining attempt for later phases, even if every wave
/// of concurrent sources uses its entire wait budget.
fn per_source_wait_budget(remaining: Duration, sources: usize) -> Duration {
    let waves = sources.div_ceil(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY).max(1);
    remaining / 2 / u32::try_from(waves).unwrap_or(u32::MAX)
}

/// Admit the next source as soon as a request finishes. Each result keeps its
/// input slot so later phases process keyspaces in the caller's order.
async fn collect_online_pack_requests<F: Future>(
    requests: impl ExactSizeIterator<Item = F>,
) -> Vec<F::Output> {
    let mut results: Vec<_> = (0..requests.len()).map(|_| None).collect();
    stream::iter(requests.zip(&mut results))
        .map(|(request, slot)| async move { *slot = Some(request.await) })
        .buffer_unordered(ONLINE_SNAPSHOT_REQUEST_CONCURRENCY)
        .collect::<()>()
        .await;
    results.into_iter().map(Option::unwrap).collect()
}

/// Discovers and validates all sources, then prepares independent ranges
/// concurrently. Every baseline precedes the caller's common backup timestamp.
fn prepare_online_pack_sources(
    names: &[String],
    pd_client: Arc<dyn PdClient>,
    pd_control: PdControl,
    runtime: Arc<Runtime>,
    config: &RestoreConfig,
    deadline: RestoreDeadline,
) -> Vec<Result<PreparedOnlinePackSource>> {
    let mut ids = HashSet::new();
    let mut sources: Vec<Result<KeyspaceMeta>> = Vec::with_capacity(names.len());
    for name in names {
        let source = (|| {
            deadline.remaining("online pack source discovery")?;
            // This synchronous lookup uses PD's own RPC timeout and leader-change
            // retries, so it can return after the attempt deadline. A PD timeout
            // fails this source; the caller can retry the backup after recovery.
            let keyspace = pd_client.load_keyspace(name.clone())?;
            if keyspace.get_name() != name
                || keyspace.get_state() != kvproto::keyspacepb::KeyspaceState::Enabled
                || ApiV2::is_default_keyspace(keyspace.get_id())
                || !ids.insert(keyspace.get_id())
            {
                return Err(box_err!(
                    "online pack requires unique ENABLED non-default keyspaces"
                ));
            }
            Ok(keyspace)
        })();
        sources.push(source);
    }
    let remaining = deadline
        .remaining("online pack operator drain budget")
        .unwrap_or_default();
    let operator_wait_timeout =
        per_source_wait_budget(remaining, sources.len()).min(config.timeout_pd_control.0);
    // Drain blocking guard installations before dropping successful guards on
    // failure. Dropping their JoinHandles would leave detached work.
    let requests = sources.into_iter().map(|keyspace| {
        let pd_client = pd_client.clone();
        let mut pd_control = pd_control.clone();
        let runtime = runtime.clone();
        async move {
            let keyspace = keyspace?;
            deadline
                .run(
                    "online pack source boundaries",
                    ensure_source_region_boundaries(
                        pd_client.as_ref(),
                        keyspace.get_id(),
                        deadline
                            .cap_timeout(config.timeout_split_regions.0, "source boundaries")?,
                    ),
                )
                .await?;
            deadline.remaining("online pack scheduling guard installation")?;
            pd_control.set_timeout(deadline.cap_timeout(
                config.timeout_pd_control.0,
                "online pack scheduling guard installation",
            )?);
            let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace.get_id());
            // The shared guard constructor blocks on its runtime; keep it
            // off the asynchronous source-preparation workers.
            let guard_control = pd_control.clone();
            let scheduling_guard = tokio::task::spawn_blocking(move || {
                RestoreScheduleGuard::install(
                    guard_control,
                    &[(start.as_slice(), end.as_slice())],
                    true,
                    &runtime,
                )
            })
            .await
            .map_err(|err| -> Error { box_err!(err) })??;
            // TODO: When batches contain many keyspaces, share an operator
            // snapshot/index after installing all their guards. Each call
            // currently fetches the global list; batches are small today.
            let regions = deadline
                .run(
                    "online pack source baseline scan",
                    scan_source_regions_after_operator_drain(
                        pd_client.as_ref(),
                        &pd_control,
                        keyspace.get_id(),
                        &scheduling_guard.state(),
                        deadline,
                        operator_wait_timeout,
                    ),
                )
                .await?;
            let initial_versions = source_region_versions(&regions);
            deadline.remaining("online pack source preparation completion")?;
            Ok(PreparedOnlinePackSource {
                keyspace,
                regions,
                initial_versions,
                scheduling_guard,
            })
        }
    });
    runtime.block_on(collect_online_pack_requests(requests))
}

fn validate_captured_source_versions<M>(
    baseline: &[SourceRegionVersion],
    snapshots: &[OnlineSnapshotShard<M>],
) -> Result<()> {
    // Capture completes out of order, but every Region's payload has already
    // been checked against its leader-local version and range.
    let mut captured = snapshots
        .iter()
        .map(|snapshot| SourceRegionVersionRef::from(&snapshot.region))
        .collect::<Vec<_>>();
    captured.sort_unstable_by(|left, right| left.start_key.cmp(right.start_key));
    validate_source_region_version_transition(baseline, &captured)
}

/// Checks publication eligibility without requiring ordinary configuration or
/// metadata timestamps to remain unchanged. The manifest keeps the metadata
/// obtained during initial discovery.
fn validate_online_pack_source_for_publication(
    expected: &KeyspaceMeta,
    current: &KeyspaceMeta,
) -> Result<()> {
    if current.get_id() != expected.get_id()
        || current.get_name() != expected.get_name()
        || current.get_state() != kvproto::keyspacepb::KeyspaceState::Enabled
    {
        return Err(box_err!(
            "source keyspace identity or state changed during online pack"
        ));
    }
    Ok(())
}

/// One source's outcome in an online pack batch. Errors do not invalidate
/// successful manifests for other keyspaces in the same batch.
pub struct OnlinePackResult<T> {
    pub keyspace_name: String,
    pub result: Result<T>,
}

/// Reclaims a finished engine's cache before publication or the next engine.
/// Keep the completed manifest alive while retrying local filesystem errors.
fn remove_online_pack_cache(path: &Path, max_retry: usize) -> Result<()> {
    let mut attempts = max_retry.max(1);
    loop {
        let result = (|| {
            fail::fail_point!("online_pack_remove_cache", |_| {
                Err(std::io::Error::other("injected cache removal failure"))
            });
            std::fs::remove_dir_all(path)
        })();
        match result {
            Ok(()) => return Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(err) => {
                attempts -= 1;
                if attempts == 0 {
                    return Err(box_err!(
                        "failed to clean online pack cache {:?}: {}",
                        path,
                        err
                    ));
                }
                warn!("retry online pack cache cleanup"; "path" => ?path, "err" => ?err);
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Packs live keyspaces at one common timestamp without reconstructing WAL or
/// creating target keyspaces. Each published manifest is independently
/// complete; a later keyspace's failure does not invalidate earlier published
/// backups while their referenced source objects remain available. New files
/// receive IDs from online PD and are written into the cluster DFS.
/// Callers must exclude concurrent DFS GC until publication completes.
///
/// Captures Regions across all source keyspaces in streamed batches grouped by
/// leader Store. Completed Regions survive partial failures; retries capture
/// only uncovered ranges.
pub fn pack_backups_from_online_snapshot_with_cfg<T>(
    reporter: Arc<dyn ReportPackBackupStepTrait>,
    cfg: PackConfig,
    names: &[String],
    mut config: RestoreConfig,
    pd_client: Arc<dyn PdClient>,
    master_key: Option<MasterKey>,
    mut summarize: impl FnMut(PackedBackupMeta) -> T,
) -> Result<Vec<OnlinePackResult<T>>> {
    if names.is_empty() || !cfg.backup_name.is_empty() {
        return Err(box_err!(
            "online pack requires keyspaces and no backup_name"
        ));
    }
    validate_online_snapshot_concurrency("capture", config.online_snapshot_capture_concurrency)?;
    config.dfs = cfg.dfs.clone();
    config.security = cfg.security;
    let runtime = Arc::new(Runtime::new().map_err(|err| -> Error { box_err!(err) })?);
    let dfs = kvengine::dfs::new_dfs_from_config(cfg.dfs);
    let work_dir = spill::create_online_pack_work_dir(cfg.data_dir.as_deref())?;
    let mut pd_control = PdControl::new(config.pd.clone(), pd_client.get_security_mgr())?;
    pd_control.set_timeout(config.timeout_pd_control.0);
    let deadline = RestoreDeadline::after(config.online_snapshot_attempt_timeout.0)?;
    let prepared = prepare_online_pack_sources(
        names,
        pd_client.clone(),
        pd_control.clone(),
        runtime.clone(),
        &config,
        deadline,
    );
    // Pending cells retain the input order while each phase filters failed
    // sources out of the shared work without discarding their errors.
    let mut outcomes: Vec<Option<Result<T>>> = (0..names.len()).map(|_| None).collect();
    let mut ready = Vec::new();
    for (index, source) in prepared.into_iter().enumerate() {
        match source {
            Ok(source) => ready.push((index, source)),
            Err(err) => outcomes[index] = Some(Err(err)),
        }
    }
    // Give each attempt independent lease and manifest ownership.
    let attempt_id = Uuid::new_v4();
    let remaining = deadline
        .remaining("online pack GC lease acquisition")
        .unwrap_or_default();
    let lease_wait_timeout =
        per_source_wait_budget(remaining, ready.len()).min(SAFE_POINT_ACQUIRE_TIMEOUT);
    let requests = ready.into_iter().map(|(index, source)| {
        let pd_client = pd_client.clone();
        let id = source.keyspace.get_id();
        let lease = async move {
            let timeout =
                deadline.cap_timeout(lease_wait_timeout, "online pack GC lease acquisition")?;
            let acquire = KeyspaceSafePointLease::pin_published_gc_safe_point(
                pd_client,
                id,
                format!("online-pack-{attempt_id}"),
            );
            tokio::time::timeout(timeout, acquire)
                .await
                .map_err(|_| -> Error {
                    box_err!(
                        "online pack GC lease acquisition timed out after {:?} for keyspace {}",
                        timeout,
                        id
                    )
                })?
        };
        async move { (index, source, lease.await) }
    });
    let lease_results = runtime.block_on(collect_online_pack_requests(requests));
    let mut indices = Vec::new();
    let mut sources = Vec::new();
    let mut leases = Vec::new();
    for (index, source, lease) in lease_results {
        match lease {
            Ok(lease) => {
                indices.push(index);
                sources.push(source);
                leases.push(lease);
            }
            Err(err) => outcomes[index] = Some(Err(err)),
        }
    }
    if !leases.is_empty() {
        // A queued source's GC can keep advancing until its lease is installed.
        // Choose one timestamp after all pins and before scanning Store membership.
        let backup_ts = match runtime.block_on(select_snapshot_ts(pd_client.as_ref(), deadline)) {
            Ok(ts) => ts,
            Err(err) => {
                runtime.block_on(KeyspaceSafePointLease::close_all(leases));
                return Err(err);
            }
        };
        let result = (|| -> Result<()> {
            let security_manager = pd_client.get_security_mgr();
            let client = box_try!(security_manager.http_client(hyper::Client::builder()));
            reporter.report_step(PackBackupStep::CaptureOnlineSnapshot);
            let mut captures = runtime.block_on(batch::capture_online_pack_sources(
                sources,
                &leases,
                &config,
                batch::CaptureContext {
                    pd_client: pd_client.clone(),
                    security_manager: &security_manager,
                    client: &client,
                    branch_ts: backup_ts,
                    timeout: config.timeout_restore_snapshot.0,
                    deadline,
                    buffer: batch::CaptureBuffer::new(
                        work_dir.path().join("captures"),
                        config.online_pack_memtable_memory_limit.0,
                    )?,
                    discovery_limit: tokio::sync::Semaphore::new(
                        ONLINE_SNAPSHOT_REQUEST_CONCURRENCY,
                    ),
                },
            ));
            let remaining = deadline
                .remaining("online pack GC safe point validation")
                .unwrap_or_default();
            let validation_timeout =
                per_source_wait_budget(remaining, captures.len()).min(SAFE_POINT_ACQUIRE_TIMEOUT);
            // Only sources sharing the unified GC barrier need a second ID.
            let unified_sources = leases
                .iter()
                .filter(|lease| lease.reader == GcSafePointReader::ClusterV1)
                .count();
            let snapshot_service_id =
                (unified_sources > 1).then(|| format!("online-pack-{attempt_id}-snapshot"));
            let snapshot_service_id = snapshot_service_id.as_deref();
            runtime.block_on(
                stream::iter(captures.iter_mut().zip(&leases)).for_each_concurrent(
                    ONLINE_SNAPSHOT_REQUEST_CONCURRENCY,
                    |((_, snapshots), lease)| async move {
                        if snapshots.is_ok() {
                            let validate = async {
                                lease
                                    .finish_capture(
                                        backup_ts,
                                        snapshot_service_id.filter(|_| {
                                            lease.reader == GcSafePointReader::ClusterV1
                                        }),
                                        deadline.capped(validation_timeout)?,
                                    )
                                    .await
                            };
                            match validate.await {
                                Ok(()) => return,
                                Err(err) => *snapshots = Err(err),
                            }
                        }
                        lease.stop_renewing();
                    },
                ),
            );
            for ((index, (keyspace, snapshots)), safe_point) in
                indices.iter().copied().zip(captures).zip(&leases)
            {
                let keyspace_work_path = work_dir.path().join(keyspace.get_id().to_string());
                let materialized = snapshots.and_then(|snapshots| {
                    deadline.remaining("online pack materialization")?;
                    safe_point.check_healthy()?;
                    fail::fail_point!("online_pack_before_keyspace_materialization", |_| {
                        Err(box_err!("injected keyspace materialization failure"))
                    });
                    materialize_online_pack(
                        snapshots,
                        &keyspace,
                        backup_ts,
                        &config,
                        pd_client.clone(),
                        dfs.clone(),
                        keyspace_work_path.clone(),
                        master_key.clone(),
                        &runtime,
                        reporter.as_ref(),
                        deadline,
                    )
                });
                // Keep the result and lease through cleanup, including for a partial engine.
                // Exhausting this budget stops the batch before another engine opens.
                if let Err(cleanup_err) =
                    remove_online_pack_cache(&keyspace_work_path, config.max_retry)
                {
                    if let Err(err) = materialized {
                        outcomes[index] = Some(Err(err));
                    }
                    return Err(cleanup_err);
                }
                let result = materialized.and_then(|packed| {
                    safe_point.check_healthy()?;
                    // Like initial discovery, this synchronous PD lookup can
                    // outlive the attempt deadline under PD failures. Publication
                    // checks the remaining budget again before writing metadata.
                    let current = pd_client.load_keyspace_by_id(keyspace.get_id())?;
                    validate_online_pack_source_for_publication(&keyspace, &current)?;
                    let path = crate::backup::packed_backup_prefixed(
                        &dfs.get_prefix(),
                        &format!(
                            "online/{}/{backup_ts:020}-{attempt_id}.packed.meta",
                            keyspace.get_id()
                        ),
                    );
                    let packed = PackedBackupMeta {
                        copyable_path: format!("{}/{path}", dfs.get_storage_name()),
                        packed_content: packed,
                    };
                    reporter.report_step(PackBackupStep::CreateMeta);
                    let data = box_try!(packed.packed_content.write_to_bytes());
                    // A timed-out PUT may still publish. Never delete shared
                    // cluster files when its publication outcome is uncertain.
                    runtime.block_on(async {
                        tokio::time::timeout(
                            deadline.remaining("online pack manifest publication")?,
                            dfs.put_object(path.clone(), data.into(), path.clone()),
                        )
                        .await
                        .map_err(|err| -> Error { box_err!(err) })??;
                        Result::Ok(())
                    })?;
                    safe_point.stop_renewing();
                    info!("online pack manifest published";
                        "path" => &packed.copyable_path, "keyspace" => &keyspace.name,
                        "backup_ts" => backup_ts);
                    outcomes[index] = Some(Ok(summarize(packed)));
                    // Publication is this keyspace's success boundary. Later
                    // failures must neither change it nor stop other sources.
                    fail::fail_point!("online_pack_after_manifest_publication", |_| {
                        Err(box_err!("injected online pack publication failure"))
                    });
                    Ok(())
                });
                // Also stop failed sources before opening the next engine.
                safe_point.stop_renewing();
                if let Err(err) = result {
                    warn!("online pack keyspace failed"; "keyspace" => &keyspace.name, "err" => ?err);
                    if outcomes[index].is_none() {
                        outcomes[index] = Some(Err(err));
                    }
                }
            }
            Ok(())
        })();
        // Drain every acquired lease after capture and materialization finish,
        // including setup failures or an early stop on cache cleanup failure.
        runtime.block_on(KeyspaceSafePointLease::close_all(leases));
        if let Err(err) = result {
            // Setup or cache cleanup can stop the remaining sources. Preserve
            // outcomes already recorded, especially published manifests.
            for index in indices {
                if outcomes[index].is_none() {
                    outcomes[index] = Some(Err(box_err!("{}", err)));
                }
            }
        }
    }
    Ok(names
        .iter()
        .cloned()
        .zip(outcomes)
        .map(|(keyspace_name, result)| OnlinePackResult {
            keyspace_name,
            result: result.expect("every online pack source has an outcome"),
        })
        .collect())
}

/// Creates a near-current branch from live source Region leader snapshots and
/// feeds it into the common keyspace restore pipeline.
#[allow(clippy::too_many_arguments)]
pub fn restore_keyspace_from_online_snapshot_with_cfg(
    config: RestoreConfig,
    keyspace_name: &str,
    target_keyspace_name: &str,
    working_path: PathBuf,
    dfs: Arc<dyn Dfs>,
    pd_client: Arc<dyn PdClient>,
    runtime: &Runtime,
    master_key: Option<MasterKey>,
    reporter: Arc<dyn ReportRestoreStepTrait>,
    limiter: Option<Arc<ThroughputLimiter>>,
) -> Result<RestoredKeyspace> {
    let capture_concurrency = validate_online_snapshot_concurrency(
        "capture",
        config.online_snapshot_capture_concurrency,
    )?;
    validate_online_snapshot_concurrency(
        "placement",
        config.online_snapshot_placement_concurrency,
    )?;
    let mut pd_control = PdControl::new(config.pd.clone(), pd_client.get_security_mgr())?;
    pd_control.set_timeout(config.timeout_pd_control.0);
    let source = runtime.block_on(pd_control.get_keyspace_by_name(keyspace_name))?;
    let target = runtime.block_on(pd_control.get_keyspace_by_name(target_keyspace_name))?;
    if source.id == target.id {
        return Err(box_err!(
            "online snapshot branch requires different source and target keyspaces"
        ));
    }
    if ApiV2::is_default_keyspace(source.id) || ApiV2::is_default_keyspace(target.id) {
        return Err(Error::RestoreWithDefaultKeyspace);
    }
    runtime.block_on(ensure_source_region_boundaries(
        pd_client.as_ref(),
        source.id,
        config.timeout_split_regions.0,
    ))?;

    let deadline = RestoreDeadline::after(config.online_snapshot_attempt_timeout.0)?;
    // RestoreShard advances the Region version at apply. Record the source
    // topology before choosing branch_ts so the final leader-local file_refs
    // observation detects any RestoreShard reflected by that observation.
    let initial_source_versions = {
        let regions = runtime.block_on(scan_source_regions(pd_client.as_ref(), source.id))?;
        source_region_versions(&regions)
    };
    let owner = format!("online-snapshot-branch-{}", Uuid::new_v4());
    let safe_point = runtime.block_on(deadline.capped(SAFE_POINT_ACQUIRE_TIMEOUT)?.run(
        "online snapshot GC lease acquisition",
        KeyspaceSafePointLease::pin_published_gc_safe_point(pd_client.clone(), source.id, owner),
    ))?;
    let result = (|| {
        let branch_ts = runtime.block_on(select_snapshot_ts(pd_client.as_ref(), deadline))?;
        safe_point.check_capture_ts(branch_ts)?;
        deadline.remaining("online snapshot source guard installation")?;
        let security_manager = pd_client.get_security_mgr();
        let client = box_try!(security_manager.http_client(hyper::Client::builder()));
        let (source_start, source_end) = ApiV2::get_keyspace_range_by_id(source.id);
        let source_ranges = vec![(source_start.as_slice(), source_end.as_slice())];
        let source_schedule_guard =
            RestoreScheduleGuard::install(pd_control.clone(), &source_ranges, true, runtime)?;
        let source_schedule_guard_state = source_schedule_guard.state();
        let regions = runtime.block_on(scan_source_regions_after_operator_drain(
            pd_client.as_ref(),
            &pd_control,
            source.id,
            &source_schedule_guard_state,
            deadline,
            deadline.remaining("source operator drain")?,
        ))?;
        let placement_plan = OnlineSnapshotPlacementPlan::new(&regions)?;
        let (target_start, target_end) = ApiV2::get_keyspace_range_by_id(target.id);
        let target_ranges = vec![(target_start.as_slice(), target_end.as_slice())];
        let target_schedule_guard =
            RestoreScheduleGuard::install(pd_control.clone(), &target_ranges, true, runtime)?;
        let target_schedule_guard_state = target_schedule_guard.state();
        let capture_schedule_guards = [
            source_schedule_guard_state.clone(),
            target_schedule_guard_state,
        ];
        // Install the target guard before the first target mutation, then run
        // one pre-capture reconciliation under both scheduling guards.
        placement_plan.prepare_target(
            target.id,
            pd_client.clone(),
            pd_control.clone(),
            &config,
            &capture_schedule_guards,
            runtime,
            deadline,
        )?;

        reporter.report_step(RestoreStep::CaptureOnlineSnapshot);
        deadline.remaining("online snapshot capture")?;
        let prepared_stores = Arc::new(tokio::sync::Mutex::new(runtime.block_on(
            prepare_current_leader_stores(
                pd_client.clone(),
                &security_manager,
                &client,
                &regions,
                branch_ts,
                config.timeout_restore_snapshot.0,
                &capture_schedule_guards,
                deadline,
            ),
        )?));
        safe_point.check_healthy()?;
        let snapshots = runtime.block_on(capture_source_regions_allowing_splits(
            pd_client.clone(),
            prepared_stores.clone(),
            &security_manager,
            &client,
            source.id,
            regions,
            branch_ts,
            config.timeout_restore_snapshot.0,
            config.max_retry,
            capture_concurrency,
            &capture_schedule_guards,
            deadline,
        ))?;
        source_schedule_guard.check_healthy()?;
        target_schedule_guard.check_healthy()?;
        drop(source_schedule_guard);
        runtime.block_on(safe_point.finish_capture(branch_ts, None, deadline))?;
        fail::fail_point!("online_snapshot_after_source_capture");
        let prepared_store_ids = runtime.block_on(async { prepared_stores.lock().await.clone() });
        info!(
            "captured online source keyspace";
            "source_keyspace_id" => source.id,
            "target_keyspace_id" => target.id,
            "branch_ts" => branch_ts,
            "regions" => snapshots.len(),
            "prepared_stores" => ?prepared_store_ids,
        );

        safe_point.check_healthy()?;
        let retain_file_filter = SourceFileRefsFilter {
            pd_client: pd_client.clone(),
            safe_point: &safe_point,
            initial_source_versions: &initial_source_versions,
            security_manager,
            client,
            runtime,
            source_keyspace_id: source.id,
            timeout: config
                .timeout_restore_snapshot
                .0
                .min(SOURCE_FILE_REFS_REQUEST_TIMEOUT),
            max_retry: config.max_retry,
            deadline,
        };
        let restored = restore_captured_online_snapshots(
            source.id,
            target.id,
            snapshots,
            working_path,
            dfs,
            config,
            pd_client.clone(),
            pd_control,
            runtime,
            branch_ts,
            master_key,
            reporter,
            limiter,
            Some(&retain_file_filter),
            deadline,
            target_schedule_guard,
        )?;
        safe_point.check_healthy()?;
        deadline.remaining("online snapshot completion")?;
        Ok(restored)
    })();

    runtime.block_on(safe_point.close());
    result
}

#[cfg(test)]
mod tests {
    use security::GetSecurityManager;
    use test_pd_client::TestPdClient;

    use super::*;

    #[tokio::test]
    async fn test_online_pack_store_barrier_ignores_only_removed_historical_tombstones() {
        struct StoreListPd(Vec<Store>);

        impl GetSecurityManager for StoreListPd {}

        impl PdClient for StoreListPd {
            fn get_all_stores_async(
                &self,
                exclude_tombstone: bool,
            ) -> pd_client::PdFuture<Vec<Store>> {
                assert!(!exclude_tombstone);
                let stores = self.0.clone();
                Box::pin(async move { Ok(stores) })
            }
        }

        let (store, waits, server) = start_prepare_store_server(Duration::ZERO);
        let mut historical = Store::default();
        historical.set_id(9);
        historical.set_state(StoreState::Tombstone);
        let mut other_historical = historical.clone();
        other_historical.set_id(10);
        let initial = vec![store.clone(), historical.clone(), other_historical];
        let security = SecurityManager::new(&Default::default()).unwrap();
        let client = security.http_client(hyper::Client::builder()).unwrap();
        let deadline = RestoreDeadline::after(Duration::from_secs(10)).unwrap();
        let barrier = OnlineSnapshotBarrier::prepare(
            &StoreListPd(initial.clone()),
            &security,
            &client,
            100,
            Duration::from_secs(5),
            deadline,
        )
        .await
        .unwrap();
        assert_eq!(waits.lock().unwrap().len(), 1);

        // Removing some or all pre-existing tombstones preserves the barrier.
        for stores in [
            initial,
            vec![store.clone(), historical.clone()],
            vec![store.clone()],
        ] {
            barrier
                .validate(&StoreListPd(stores), deadline)
                .await
                .unwrap();
        }

        // New IDs remain unsafe even when already tombstoned, or when their
        // registration coincides with deletion of a historical tombstone.
        for state in [StoreState::Up, StoreState::Tombstone] {
            let mut joined = Store::default();
            joined.set_id(11);
            joined.set_state(state);
            for stores in [
                vec![store.clone(), historical.clone(), joined.clone()],
                vec![store.clone(), joined.clone()],
            ] {
                let err = barrier
                    .validate(&StoreListPd(stores), deadline)
                    .await
                    .unwrap_err();
                assert!(err.to_string().contains("Store membership changed"));
            }
        }

        // Disappearance of a prepared Store must still invalidate the attempt.
        let err = barrier
            .validate(&StoreListPd(vec![historical]), deadline)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Store membership changed"));
        server.abort();
    }

    fn start_prepare_store_server(
        phase_delay: Duration,
    ) -> (Store, Arc<Mutex<Vec<u64>>>, JoinHandle<()>) {
        start_prepare_store_server_with_statuses(phase_delay, Vec::new())
    }

    /// `fail_statuses` are returned in order before the server succeeds. Each
    /// observed entry is the server wait parameter from that attempt.
    fn start_prepare_store_server_with_statuses(
        phase_delay: Duration,
        fail_statuses: Vec<StatusCode>,
    ) -> (Store, Arc<Mutex<Vec<u64>>>, JoinHandle<()>) {
        use std::{collections::VecDeque, convert::Infallible};

        use hyper::{
            Response, Server,
            service::{make_service_fn, service_fn},
        };

        let waits = Arc::new(Mutex::new(Vec::new()));
        let observed_waits = waits.clone();
        let fail_statuses = Arc::new(Mutex::new(VecDeque::from(fail_statuses)));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let service = make_service_fn(move |_| {
            let waits = waits.clone();
            let fail_statuses = fail_statuses.clone();
            async move {
                Ok::<_, Infallible>(service_fn(move |request: Request<Body>| {
                    let waits = waits.clone();
                    let fail_statuses = fail_statuses.clone();
                    async move {
                        assert_eq!(request.method(), http::Method::POST);
                        assert_eq!(request.uri().path(), "/kvengine/online-snapshot/prepare");
                        let params =
                            url::form_urlencoded::parse(request.uri().query().unwrap().as_bytes())
                                .collect::<std::collections::HashMap<_, _>>();
                        assert_eq!(params.get("branch_ts").unwrap(), "100");
                        let wait = params
                            .get("wait_timeout_secs")
                            .unwrap()
                            .parse::<u64>()
                            .unwrap();
                        assert!((1..=600).contains(&wait));
                        waits.lock().unwrap().push(wait);
                        if let Some(status) = fail_statuses.lock().unwrap().pop_front() {
                            return Ok(Response::builder()
                                .status(status)
                                .body(Body::from("prepare failed"))
                                .unwrap());
                        }
                        tokio::time::sleep(phase_delay).await;
                        // Send a chunk with the headers before delaying the rest
                        // of the body, exercising the complete request budget.
                        let chunks = stream::once(async {
                            Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"start"))
                        })
                        .chain(stream::once(async move {
                            tokio::time::sleep(phase_delay).await;
                            Ok(bytes::Bytes::from_static(b"done"))
                        }));
                        Ok::<_, Infallible>(Response::new(Body::wrap_stream(chunks)))
                    }
                }))
            }
        });
        let server = tokio::spawn(async move {
            Server::from_tcp(listener)
                .unwrap()
                .serve(service)
                .await
                .unwrap();
        });
        let mut store = Store::default();
        store.set_id(1);
        store.set_status_address(address.to_string());
        (store, observed_waits, server)
    }

    #[tokio::test]
    async fn test_prepare_store_clamps_server_wait_without_rejecting_client_timeouts() {
        let (store, waits, server) = start_prepare_store_server(Duration::ZERO);
        let security = SecurityManager::new(&Default::default()).unwrap();
        let client = security.http_client(hyper::Client::builder()).unwrap();
        for timeout in [
            Duration::from_secs(900),
            Duration::from_secs(600),
            Duration::from_secs(30),
            Duration::from_secs(1),
            Duration::from_millis(500),
        ] {
            prepare_store(&security, &client, &store, 100, timeout)
                .await
                .unwrap();
        }
        assert_eq!(*waits.lock().unwrap(), [600, 600, 30, 1, 1]);
        server.abort();
    }

    #[tokio::test]
    async fn test_prepare_store_preserves_subsecond_budget_across_headers_and_body() {
        let security = SecurityManager::new(&Default::default()).unwrap();
        let client = security.http_client(hyper::Client::builder()).unwrap();
        let timeout = Duration::from_millis(200);
        let (store, waits, server) = start_prepare_store_server(Duration::from_millis(125));
        let error = tokio::time::timeout(
            Duration::from_millis(750),
            prepare_store(&security, &client, &store, 100, timeout),
        )
        .await
        .expect("the client budget must not be rounded up to one second")
        .unwrap_err();
        assert!(
            matches!(error, Error::HttpRequestError(HttpRequestError::Timeout(_, actual)) if actual == timeout)
        );
        assert_eq!(*waits.lock().unwrap(), [1]);
        server.abort();
    }

    #[tokio::test]
    async fn test_prepare_store_retries_transient_failures_until_success() {
        let (store, waits, server) = start_prepare_store_server_with_statuses(
            Duration::ZERO,
            vec![StatusCode::SERVICE_UNAVAILABLE, StatusCode::REQUEST_TIMEOUT],
        );
        let security = SecurityManager::new(&Default::default()).unwrap();
        let client = security.http_client(hyper::Client::builder()).unwrap();
        prepare_store(&security, &client, &store, 100, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(*waits.lock().unwrap(), [2, 2, 2]);
        server.abort();
    }

    #[tokio::test]
    async fn test_prepare_store_does_not_retry_precondition_failure() {
        let (store, waits, server) = start_prepare_store_server_with_statuses(
            Duration::ZERO,
            vec![StatusCode::PRECONDITION_FAILED],
        );
        let security = SecurityManager::new(&Default::default()).unwrap();
        let client = security.http_client(hyper::Client::builder()).unwrap();
        let error = prepare_store(&security, &client, &store, 100, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("412"));
        assert_eq!(*waits.lock().unwrap(), [2]);
        server.abort();
    }

    #[tokio::test]
    async fn test_prepare_store_retries_connection_resets_until_timeout() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            loop {
                if let Ok((stream, _)) = listener.accept().await {
                    drop(stream);
                }
            }
        });
        let security = SecurityManager::new(&Default::default()).unwrap();
        let client = security.http_client(hyper::Client::builder()).unwrap();
        let mut store = Store::default();
        store.set_id(1);
        store.set_status_address(address.to_string());
        let timeout = Duration::from_millis(500);
        let started = std::time::Instant::now();
        let error = prepare_store(&security, &client, &store, 100, timeout)
            .await
            .unwrap_err();
        let elapsed = started.elapsed();
        assert!(
            elapsed + Duration::from_millis(150) >= timeout,
            "prepare returned before its budget: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "prepare kept retrying past its budget: {elapsed:?}"
        );
        assert!(
            matches!(error, Error::HttpRequestError(HttpRequestError::Timeout(_, actual)) if actual == timeout),
            "{error}"
        );
        server.abort();
    }

    #[derive(Default)]
    struct LeaseTestPd {
        initial_delay: Duration,
        renewal_results: Mutex<
            std::collections::VecDeque<tokio::sync::oneshot::Receiver<pd_client::Result<u64>>>,
        >,
        acquired: std::sync::Mutex<HashSet<u32>>,
        renewal_calls: std::sync::Mutex<std::collections::HashMap<u32, usize>>,
        immediate_renewals: bool,
        active_renewals: Arc<std::sync::atomic::AtomicUsize>,
        renewal_started: tokio::sync::Notify,
        active_removals: Arc<std::sync::atomic::AtomicUsize>,
        peak_removals: std::sync::atomic::AtomicUsize,
        removal_calls: std::sync::atomic::AtomicUsize,
        removal_delay: Option<Duration>,
    }

    impl GetSecurityManager for LeaseTestPd {}

    impl PdClient for LeaseTestPd {
        fn update_keyspace_service_safe_point(
            &self,
            keyspace_id: u32,
            _: String,
            _: txn_types::TimeStamp,
            ttl: Duration,
        ) -> pd_client::PdFuture<u64> {
            assert_eq!(ttl, SAFE_POINT_TTL);
            if self.acquired.lock().unwrap().insert(keyspace_id) {
                let delay = self.initial_delay;
                return Box::pin(async move {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    Ok(0)
                });
            }
            *self
                .renewal_calls
                .lock()
                .unwrap()
                .entry(keyspace_id)
                .or_default() += 1;
            if self.immediate_renewals {
                return Box::pin(async { Ok(0) });
            }
            let reply = self.renewal_results.lock().unwrap().pop_front();
            let active = self.active_renewals.clone();
            active.fetch_add(1, Ordering::SeqCst);
            self.renewal_started.notify_one();
            Box::pin(async move {
                tikv_util::defer!({
                    active.fetch_sub(1, Ordering::SeqCst);
                });
                match reply {
                    Some(reply) => reply.await.unwrap(),
                    None => futures::future::pending().await,
                }
            })
        }

        fn remove_keyspace_service_safe_point(
            &self,
            keyspace_id: u32,
            _: String,
        ) -> pd_client::PdFuture<u64> {
            // No removal may start while any source is still renewing.
            assert_eq!(self.active_renewals.load(Ordering::SeqCst), 0);
            self.removal_calls.fetch_add(1, Ordering::SeqCst);
            let active = self.active_removals.clone();
            let current = active.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak_removals.fetch_max(current, Ordering::SeqCst);
            let delay = self.removal_delay;
            Box::pin(async move {
                tikv_util::defer!({
                    active.fetch_sub(1, Ordering::SeqCst);
                });
                match delay {
                    Some(delay) => {
                        tokio::time::sleep(delay).await;
                        if keyspace_id == 1 {
                            return Err(pd_client::Error::Other(box_err!("removal failed")));
                        }
                        Ok(0)
                    }
                    None => futures::future::pending().await,
                }
            })
        }
    }

    async fn acquire_gc_lease_with_reply(
        initial_delay: Duration,
    ) -> (
        KeyspaceSafePointLease,
        Arc<LeaseTestPd>,
        tokio::sync::oneshot::Sender<pd_client::Result<u64>>,
    ) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let pd = Arc::new(LeaseTestPd {
            initial_delay,
            renewal_results: Mutex::new([rx].into()),
            removal_delay: Some(Duration::ZERO),
            ..Default::default()
        });
        let lease = KeyspaceSafePointLease::acquire(
            pd.clone(),
            1,
            "validity-test".into(),
            GcSafePointReader::KeyspaceV2,
            100,
        )
        .await
        .unwrap();
        (lease, pd, tx)
    }

    #[derive(Default)]
    struct GcPinTestPd {
        reads: Mutex<std::collections::VecDeque<(GcSafePointReader, pd_client::Result<u64>)>>,
        writes: Mutex<Vec<(u32, String, u64)>>,
        write_results: Mutex<std::collections::VecDeque<pd_client::Result<u64>>>,
        write_delay: Duration,
    }

    impl GcPinTestPd {
        fn next(&self, api: GcSafePointReader) -> pd_client::Result<u64> {
            let (expected, value) = self
                .reads
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected GC read");
            assert_eq!(api, expected);
            value
        }
    }

    impl GetSecurityManager for GcPinTestPd {}

    impl PdClient for GcPinTestPd {
        fn get_gc_safe_point_v2(&self, keyspace_id: u32) -> pd_client::PdFuture<u64> {
            assert_eq!(keyspace_id, 7);
            let result = self.next(GcSafePointReader::KeyspaceV2);
            Box::pin(async { result })
        }

        fn get_gc_safe_point(&self) -> pd_client::PdFuture<u64> {
            let result = self.next(GcSafePointReader::ClusterV1);
            Box::pin(async { result })
        }

        fn update_keyspace_service_safe_point(
            &self,
            id: u32,
            owner: String,
            ts: txn_types::TimeStamp,
            ttl: Duration,
        ) -> pd_client::PdFuture<u64> {
            self.writes
                .lock()
                .unwrap()
                .push((id, owner, ts.into_inner()));
            assert_eq!(ttl, SAFE_POINT_TTL);
            let result = self
                .write_results
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected GC pin");
            let delay = self.write_delay;
            Box::pin(async move {
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                result
            })
        }

        fn remove_keyspace_service_safe_point(
            &self,
            id: u32,
            owner: String,
        ) -> pd_client::PdFuture<u64> {
            assert_eq!((id, owner.as_str()), (7, "pack"));
            Box::pin(async { Ok(0) })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_renewal_waits_for_validation_and_uses_promoted_pin() {
        for api in [GcSafePointReader::KeyspaceV2, GcSafePointReader::ClusterV1] {
            let pd = Arc::new(GcPinTestPd {
                reads: Mutex::new([(api, Ok(10))].into()),
                write_results: Mutex::new([Ok(10), Ok(10), Ok(20)].into()),
                write_delay: Duration::from_secs(4),
                ..Default::default()
            });
            let renewal_due = Instant::now() + LEASE_RENEW_INTERVAL;
            let lease = KeyspaceSafePointLease::acquire(pd.clone(), 7, "pack".into(), api, 10)
                .await
                .unwrap();

            // Start validation two seconds before renewal, and hold its PD write
            // open across the renewal timer.
            tokio::time::sleep_until(renewal_due - Duration::from_secs(2)).await;
            {
                let validation =
                    lease.finish_capture(20, None, RestoreDeadline::after(SAFE_POINT_TTL).unwrap());
                tokio::pin!(validation);
                assert!(futures::poll!(&mut validation).is_pending());
                tokio::time::sleep_until(renewal_due + Duration::from_secs(1)).await;
                assert_eq!(pd.writes.lock().unwrap().len(), 2);
                validation.await.unwrap();
            }

            let renewal_started = Instant::now();
            tokio::task::yield_now().await;
            assert_eq!(pd.writes.lock().unwrap()[2], (7, "pack".to_owned(), 20));
            tokio::time::advance(pd.write_delay).await;
            tokio::task::yield_now().await;
            assert_eq!(
                *lease.valid_until.lock().unwrap(),
                renewal_started + SAFE_POINT_TTL
            );
            lease.close().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_pin_validation_deadline_includes_wait_for_renewal() {
        let pd = Arc::new(GcPinTestPd {
            reads: Mutex::new([(GcSafePointReader::KeyspaceV2, Ok(10))].into()),
            write_results: Mutex::new([Ok(10), Ok(10)].into()),
            write_delay: Duration::from_secs(4),
            ..Default::default()
        });
        let renewal_due = Instant::now() + LEASE_RENEW_INTERVAL;
        let lease = KeyspaceSafePointLease::acquire(
            pd.clone(),
            7,
            "pack".into(),
            GcSafePointReader::KeyspaceV2,
            10,
        )
        .await
        .unwrap();
        tokio::time::sleep_until(renewal_due + Duration::from_secs(1)).await;
        assert_eq!(pd.writes.lock().unwrap().len(), 2);
        let deadline = RestoreDeadline::after(Duration::from_secs(1)).unwrap();
        let err = lease.finish_capture(20, None, deadline).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("deadline exceeded during online snapshot GC pin validation")
        );
        assert_eq!(pd.writes.lock().unwrap().len(), 2);
        assert_eq!(lease.renewal_target.lock().await.safe_point, 10);
        lease.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_lease_pins_source_keyspace_and_validates_original_gc_watermark() {
        use GcSafePointReader::*;
        use pd_client::Error::{GcOnInvalidKeyspace, Incompatible};

        for api in [KeyspaceV2, ClusterV1] {
            for (validation, pin_result) in [
                (Ok(10), Some(Ok(10))),
                (Ok(10), Some(Ok(9))),
                (Ok(10), Some(Ok(11))),
                (Ok(10), Some(Err(Incompatible))),
                (Ok(11), None),
                (Err(Incompatible), None),
                (Err(GcOnInvalidKeyspace(7)), None),
            ] {
                let should_pass = matches!(pin_result, Some(Ok(minimum)) if minimum <= 10);
                let expected_writes = if pin_result.is_some() { 2 } else { 1 };
                let pd = Arc::new(GcPinTestPd::default());
                pd.write_results
                    .lock()
                    .unwrap()
                    .extend(std::iter::once(Ok(10)).chain(pin_result));
                {
                    let mut reads = pd.reads.lock().unwrap();
                    if api == ClusterV1 {
                        reads.push_back((KeyspaceV2, Err(GcOnInvalidKeyspace(7))));
                    }
                    reads.extend([(api, Ok(10)), (api, validation)]);
                }
                let lease = KeyspaceSafePointLease::pin_published_gc_safe_point(
                    pd.clone(),
                    7,
                    "pack".into(),
                )
                .await
                .unwrap();
                assert_eq!(*pd.writes.lock().unwrap(), [(7, "pack".to_owned(), 10)]);
                let result = lease
                    .finish_capture(20, None, RestoreDeadline::after(SAFE_POINT_TTL).unwrap())
                    .await;
                assert_eq!(result.is_ok(), should_pass);
                assert_eq!(
                    lease.renewal_target.lock().await.safe_point,
                    if should_pass { 20 } else { 10 }
                );
                assert!(pd.reads.lock().unwrap().is_empty());
                assert!(pd.write_results.lock().unwrap().is_empty());
                assert_eq!(
                    *pd.writes.lock().unwrap(),
                    vec![(7, "pack".to_owned(), 10); expected_writes]
                );
                lease.close().await;
            }
        }
    }

    #[tokio::test]
    async fn test_gc_read_errors_stop_snapshot_before_acquiring_lease() {
        use GcSafePointReader::*;
        use pd_client::Error::{GcOnInvalidKeyspace, Incompatible, KeyspaceNotFound};

        for reads in [
            vec![(KeyspaceV2, Err(KeyspaceNotFound(7)))],
            vec![(KeyspaceV2, Err(Incompatible))],
            vec![
                (KeyspaceV2, Err(GcOnInvalidKeyspace(7))),
                (ClusterV1, Err(Incompatible)),
            ],
        ] {
            let pd = Arc::new(GcPinTestPd {
                reads: Mutex::new(reads.into()),
                ..Default::default()
            });
            let result =
                KeyspaceSafePointLease::pin_published_gc_safe_point(pd.clone(), 7, "pack".into())
                    .await;
            assert!(matches!(result, Err(Error::PdError(_))));
            assert!(pd.reads.lock().unwrap().is_empty());
            assert!(pd.writes.lock().unwrap().is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_gc_pin_retries_only_after_publication_reaches_pd_minimum() {
        let pd = Arc::new(GcPinTestPd::default());
        pd.reads.lock().unwrap().extend(
            [100, 100, 119, 120, 125, 135].map(|ts| (GcSafePointReader::KeyspaceV2, Ok(ts))),
        );
        // PD advances again before the attempt at 120. Publication then skips over 130.
        pd.write_results
            .lock()
            .unwrap()
            .extend([Ok(120), Ok(130), Ok(135)]);
        let lease =
            KeyspaceSafePointLease::pin_published_gc_safe_point(pd.clone(), 7, "pack".into())
                .await
                .unwrap();

        let writes: Vec<_> = pd
            .writes
            .lock()
            .unwrap()
            .iter()
            .map(|&(_, _, ts)| ts)
            .collect();
        assert_eq!(writes, [100, 120, 135]);
        assert_eq!(lease.pinned_safe_point, 135);
        lease.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_online_snapshot_waits_to_pin_published_gc_safe_point() {
        let id = txn_types::NULL_KEYSPACE_ID;
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        pd.advance_txn_safe_point(id, 20.into()).await.unwrap();
        pd.advance_gc_safe_point(id, 10.into()).await.unwrap();

        // Wait while the GC worker is resolving locks up to 20.
        let acquire =
            KeyspaceSafePointLease::pin_published_gc_safe_point(pd.clone(), id, "pack".into());
        tokio::pin!(acquire);
        assert!(futures::poll!(&mut acquire).is_pending());

        // A second GC round can move the lower bound again before the next lease.
        pd.advance_txn_safe_point(id, 30.into()).await.unwrap();
        for gc_ts in [10, 15, 20, 25] {
            pd.advance_gc_safe_point(id, gc_ts.into()).await.unwrap();
            tokio::time::advance(SAFE_POINT_ACQUIRE_RETRY_INTERVAL).await;
            assert!(futures::poll!(&mut acquire).is_pending());
        }
        pd.advance_gc_safe_point(id, 30.into()).await.unwrap();
        let lease = tokio::time::timeout(2 * SAFE_POINT_ACQUIRE_RETRY_INTERVAL, acquire)
            .await
            .unwrap()
            .unwrap();
        let advance = || pd.advance_txn_safe_point(id, 40.into());
        assert_eq!(advance().await.unwrap().1, 30.into());
        lease.close().await;
        assert_eq!(advance().await.unwrap().1, 40.into());
    }

    #[tokio::test(start_paused = true)]
    async fn test_capture_rejects_keyspace_v2_read_after_switch_to_unified_gc() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        pd.set_keyspace_gc_scopes([(1, true)]);
        let lease =
            KeyspaceSafePointLease::pin_published_gc_safe_point(pd.clone(), 1, "pack".into())
                .await
                .unwrap();
        pd.set_keyspace_gc_scopes([(1, false)]);

        let err = lease
            .finish_capture(100, None, RestoreDeadline::after(SAFE_POINT_TTL).unwrap())
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::PdError(pd_client::Error::GcOnInvalidKeyspace(1))
        ));
        assert_eq!(lease.renewal_target.lock().await.safe_point, 0);
        lease.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_cluster_v1_read_pins_shared_gc_for_source_keyspace() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        pd.set_keyspace_gc_scopes([(1, false)]);
        assert_eq!(pd.set_gc_safe_point(15).unwrap(), 15);
        let lease =
            KeyspaceSafePointLease::pin_published_gc_safe_point(pd.clone(), 1, "pack".into())
                .await
                .unwrap();
        assert_eq!(lease.reader, GcSafePointReader::ClusterV1);
        assert_eq!(pd.set_gc_safe_point(30).unwrap(), 15);
        lease
            .finish_capture(100, None, RestoreDeadline::after(SAFE_POINT_TTL).unwrap())
            .await
            .unwrap();
        lease.close().await;
        assert_eq!(pd.set_gc_safe_point(30).unwrap(), 30);
        assert_eq!(pd.get_gc_safe_point().await.unwrap(), 30);
    }

    #[tokio::test(start_paused = true)]
    async fn test_pack_snapshot_renewal_preserves_shared_capture_pin() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        pd.set_keyspace_gc_scopes([(1, false), (2, false)]);
        assert_eq!(pd.set_gc_safe_point(100).unwrap(), 100);

        let first_renewal = Instant::now() + LEASE_RENEW_INTERVAL;
        let first =
            KeyspaceSafePointLease::pin_published_gc_safe_point(pd.clone(), 1, "pack".into())
                .await
                .unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
        let second =
            KeyspaceSafePointLease::pin_published_gc_safe_point(pd.clone(), 2, "pack".into())
                .await
                .unwrap();
        let deadline = RestoreDeadline::after(SAFE_POINT_TTL).unwrap();
        first
            .finish_capture(200, Some("pack-snapshot"), deadline)
            .await
            .unwrap();

        // Only the first source has renewed. GC must still respect the capture pin.
        tokio::time::sleep_until(first_renewal + Duration::from_secs(1)).await;
        assert_eq!(pd.set_gc_safe_point(300).unwrap(), 100);
        second
            .finish_capture(200, Some("pack-snapshot"), deadline)
            .await
            .unwrap();

        // Once the old pin expires, only the renewed snapshot pin blocks GC.
        tokio::time::sleep(SAFE_POINT_TTL + Duration::from_secs(1)).await;
        assert_eq!(pd.set_gc_safe_point(300).unwrap(), 200);
        KeyspaceSafePointLease::close_all(vec![first, second]).await;
        assert_eq!(pd.set_gc_safe_point(300).unwrap(), 300);
    }

    #[tokio::test(start_paused = true)]
    async fn test_capture_rejects_gc_progress_before_renewal_detects_lost_pin() {
        let id = txn_types::NULL_KEYSPACE_ID;
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        let lease =
            KeyspaceSafePointLease::pin_published_gc_safe_point(pd.clone(), id, "pack".into())
                .await
                .unwrap();
        pd.remove_keyspace_service_safe_point(id, "pack".into())
            .await
            .unwrap();
        pd.advance_txn_safe_point(id, 10.into()).await.unwrap();
        lease.check_healthy().unwrap();
        let err = lease
            .finish_capture(100, None, RestoreDeadline::after(SAFE_POINT_TTL).unwrap())
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::PdError(pd_client::Error::UnsafeServiceGcSafePoint { .. })
        ));
        assert_eq!(lease.renewal_target.lock().await.safe_point, 0);
        lease.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_capture_advances_lease_to_snapshot_ts_on_next_renewal() {
        let id = txn_types::NULL_KEYSPACE_ID;
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        pd.advance_txn_safe_point(id, 100.into()).await.unwrap();
        pd.advance_gc_safe_point(id, 100.into()).await.unwrap();
        let lease =
            KeyspaceSafePointLease::pin_published_gc_safe_point(pd.clone(), id, "pack".into())
                .await
                .unwrap();
        assert!(matches!(
            lease.check_capture_ts(99),
            Err(Error::TsError(100, 99))
        ));
        lease.check_capture_ts(100).unwrap();
        let advance = || pd.advance_txn_safe_point(id, 300.into());
        lease
            .finish_capture(200, None, RestoreDeadline::after(SAFE_POINT_TTL).unwrap())
            .await
            .unwrap();
        assert_eq!(advance().await.unwrap().1, 100.into());
        for _ in 0..2 {
            tokio::time::sleep(LEASE_RENEW_INTERVAL + Duration::from_secs(1)).await;
            assert_eq!(advance().await.unwrap().1, 200.into());
        }
        lease.close().await;
        assert_eq!(advance().await.unwrap().1, 300.into());
    }

    #[tokio::test(start_paused = true)]
    async fn test_gc_lease_retries_renewal_failure_before_expiry() {
        let (lease, pd, reply) = acquire_gc_lease_with_reply(Duration::ZERO).await;
        let initial_deadline = *lease.valid_until.lock().unwrap();
        let (retry_reply, rx) = tokio::sync::oneshot::channel();
        pd.renewal_results.lock().unwrap().push_back(rx);
        pd.renewal_started.notified().await;
        reply
            .send(Err(pd_client::Error::Other(box_err!("PD unavailable"))))
            .unwrap();
        tokio::task::yield_now().await;
        lease.check_healthy().unwrap();
        assert_eq!(*lease.valid_until.lock().unwrap(), initial_deadline);

        pd.renewal_started.notified().await;
        let retry_started_at = Instant::now();
        retry_reply.send(Ok(0)).unwrap();
        tokio::task::yield_now().await;
        assert_eq!(
            *lease.valid_until.lock().unwrap(),
            retry_started_at + SAFE_POINT_TTL
        );
        tokio::time::sleep_until(initial_deadline).await;
        lease.check_healthy().unwrap();
        lease.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_gc_lease_failed_renewal_does_not_extend_validity() {
        let (lease, pd, reply) = acquire_gc_lease_with_reply(Duration::ZERO).await;
        let initial_deadline = *lease.valid_until.lock().unwrap();
        pd.renewal_started.notified().await;
        reply
            .send(Err(pd_client::Error::Other(box_err!("PD unavailable"))))
            .unwrap();
        tokio::task::yield_now().await;
        lease.check_healthy().unwrap();
        pd.renewal_started.notified().await;
        tokio::time::sleep_until(initial_deadline).await;
        assert_eq!(*lease.valid_until.lock().unwrap(), initial_deadline);
        assert!(lease.check_healthy().is_err());
        lease.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_gc_lease_rejects_unsafe_safepoint_without_retry() {
        let (lease, pd, reply) = acquire_gc_lease_with_reply(Duration::ZERO).await;
        pd.renewal_started.notified().await;
        reply
            .send(Err(pd_client::Error::UnsafeServiceGcSafePoint {
                requested: 100.into(),
                current_minimal: 101.into(),
            }))
            .unwrap();
        tokio::task::yield_now().await;
        assert!(Instant::now() < *lease.valid_until.lock().unwrap());
        assert!(lease.check_healthy().is_err());
        assert!(lease.renew_task.is_finished());
        lease.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_gc_lease_rejects_initial_acknowledgement_at_expiry() {
        let pd = Arc::new(LeaseTestPd {
            initial_delay: SAFE_POINT_TTL,
            ..Default::default()
        });
        let error = KeyspaceSafePointLease::acquire(
            pd,
            1,
            "validity-test".into(),
            GcSafePointReader::KeyspaceV2,
            100,
        )
        .await
        .err()
        .expect("initial acquisition must fail at its conservative deadline");
        assert!(error.to_string().contains("exceeded its TTL"));
    }

    #[tokio::test(start_paused = true)]
    async fn test_gc_lease_expires_with_pending_renewal() {
        let (lease, pd, _reply) = acquire_gc_lease_with_reply(Duration::ZERO).await;
        pd.renewal_started.notified().await;
        assert_eq!(pd.active_renewals.load(Ordering::SeqCst), 1);
        tokio::time::advance(SAFE_POINT_TTL).await;
        assert!(lease.check_healthy().is_err());
        lease.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_gc_lease_health_check_detects_expiry_without_renewer() {
        let (lease, _, _reply) = acquire_gc_lease_with_reply(Duration::ZERO).await;
        // Simulate a renewer that cannot run; health checks must enforce TTL
        // independently of the background task's progress.
        lease.renew_task.abort();
        tokio::time::advance(SAFE_POINT_TTL).await;
        assert!(lease.healthy.load(Ordering::Acquire));
        assert!(lease.check_healthy().is_err());
        assert!(!lease.healthy.load(Ordering::Acquire));
        lease.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_gc_lease_late_success_cannot_hide_expiry() {
        let (lease, pd, reply) = acquire_gc_lease_with_reply(Duration::ZERO).await;
        let initial_deadline = *lease.valid_until.lock().unwrap();
        pd.renewal_started.notified().await;
        reply.send(Ok(0)).unwrap();
        // Make both the reply and timeout ready before polling the renewer.
        // No health check has observed expiry before the late success arrives.
        tokio::time::advance(SAFE_POINT_TTL).await;
        tokio::task::yield_now().await;
        assert_eq!(pd.active_renewals.load(Ordering::SeqCst), 0);
        assert_eq!(*lease.valid_until.lock().unwrap(), initial_deadline);
        assert!(lease.check_healthy().is_err());
        tokio::time::advance(SAFE_POINT_TTL).await;
        assert!(lease.check_healthy().is_err());
        lease.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_gc_lease_renewal_deadline_uses_request_start() {
        let started_at = Instant::now();
        let (lease, pd, reply) = acquire_gc_lease_with_reply(Duration::from_secs(10)).await;
        assert_eq!(
            *lease.valid_until.lock().unwrap(),
            started_at + SAFE_POINT_TTL
        );
        pd.renewal_started.notified().await;
        let renewal_started_at = Instant::now();
        tokio::time::advance(Duration::from_secs(5)).await;
        reply.send(Ok(0)).unwrap();
        tokio::task::yield_now().await;
        assert_eq!(
            *lease.valid_until.lock().unwrap(),
            renewal_started_at + SAFE_POINT_TTL
        );
        tokio::time::sleep_until(started_at + SAFE_POINT_TTL).await;
        lease.check_healthy().unwrap();
        tokio::time::sleep_until(renewal_started_at + SAFE_POINT_TTL).await;
        assert!(lease.check_healthy().is_err());
        lease.close().await;
    }

    async fn acquire_stalled_gc_leases(pd: Arc<LeaseTestPd>) -> Vec<KeyspaceSafePointLease> {
        let count = ONLINE_SNAPSHOT_REQUEST_CONCURRENCY * 2 + 1;
        let mut leases = Vec::new();
        for id in 1..=count {
            leases.push(
                KeyspaceSafePointLease::acquire(
                    pd.clone(),
                    id as u32,
                    "cleanup-test".into(),
                    GcSafePointReader::KeyspaceV2,
                    100,
                )
                .await
                .unwrap(),
            );
        }
        tokio::time::timeout(LEASE_RENEW_INTERVAL + Duration::from_secs(1), async {
            while pd.active_renewals.load(Ordering::SeqCst) < count {
                pd.renewal_started.notified().await;
            }
        })
        .await
        .expect("every lease must have a pending renewal before cleanup");
        leases
    }

    #[tokio::test(start_paused = true)]
    async fn test_finished_gc_leases_stop_while_unfinished_source_keeps_renewing() {
        let pd = Arc::new(LeaseTestPd {
            immediate_renewals: true,
            removal_delay: Some(Duration::ZERO),
            ..Default::default()
        });
        let mut leases = Vec::new();
        for id in 1..=3 {
            leases.push(
                KeyspaceSafePointLease::acquire(
                    pd.clone(),
                    id,
                    "batch".into(),
                    GcSafePointReader::KeyspaceV2,
                    100,
                )
                .await
                .unwrap(),
            );
        }
        // Published and failed sources stop immediately; the remaining source
        // still needs protection throughout its materialization.
        leases[0].stop_renewing();
        leases[1].stop_renewing();
        let renewal_count =
            (SAFE_POINT_TTL.as_secs() / LEASE_RENEW_INTERVAL.as_secs() + 1) as usize;
        for _ in 0..renewal_count {
            tokio::time::advance(LEASE_RENEW_INTERVAL).await;
            tokio::task::yield_now().await;
            leases[2].check_healthy().unwrap();
        }
        assert!(leases[0].renew_task.is_finished());
        assert!(leases[1].renew_task.is_finished());
        assert_eq!(
            *pd.renewal_calls.lock().unwrap(),
            std::collections::HashMap::from([(3, renewal_count)])
        );
        assert_eq!(pd.removal_calls.load(Ordering::SeqCst), 0);
        KeyspaceSafePointLease::close_all(leases).await;
        assert_eq!(pd.removal_calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn test_finished_gc_lease_cancels_pending_renewal_before_batch_cleanup() {
        let (lease, pd, _reply) = acquire_gc_lease_with_reply(Duration::ZERO).await;
        pd.renewal_started.notified().await;
        assert_eq!(pd.active_renewals.load(Ordering::SeqCst), 1);
        lease.stop_renewing();
        tokio::task::yield_now().await;
        assert_eq!(pd.active_renewals.load(Ordering::SeqCst), 0);
        assert!(lease.renew_task.is_finished());
        assert!(lease.check_healthy().is_err());
        assert_eq!(pd.removal_calls.load(Ordering::SeqCst), 0);
        lease.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_gc_lease_cleanup_stops_all_renewers_and_bounds_removal_concurrency() {
        let pd = Arc::new(LeaseTestPd {
            removal_delay: Some(Duration::from_secs(1)),
            ..Default::default()
        });
        let leases = acquire_stalled_gc_leases(pd.clone()).await;
        let count = leases.len();
        let started = tokio::time::Instant::now();
        KeyspaceSafePointLease::close_all(leases).await;
        assert!(started.elapsed() < SAFE_POINT_CLEANUP_TIMEOUT);
        // One failed removal must not prevent the remaining sources' cleanup.
        assert_eq!(pd.removal_calls.load(Ordering::SeqCst), count);
        assert_eq!(
            pd.peak_removals.load(Ordering::SeqCst),
            ONLINE_SNAPSHOT_REQUEST_CONCURRENCY
        );
        assert_eq!(pd.active_removals.load(Ordering::SeqCst), 0);
        assert_eq!(pd.active_renewals.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn test_gc_lease_cleanup_stops_at_shared_deadline_with_stalled_removals() {
        let pd = Arc::new(LeaseTestPd::default());
        let leases = acquire_stalled_gc_leases(pd.clone()).await;
        let started = tokio::time::Instant::now();
        KeyspaceSafePointLease::close_all(leases).await;
        assert_eq!(started.elapsed(), SAFE_POINT_CLEANUP_TIMEOUT);
        assert_eq!(
            pd.removal_calls.load(Ordering::SeqCst),
            ONLINE_SNAPSHOT_REQUEST_CONCURRENCY
        );
        assert_eq!(pd.active_removals.load(Ordering::SeqCst), 0);
        assert_eq!(pd.active_renewals.load(Ordering::SeqCst), 0);
        tokio::time::sleep(SAFE_POINT_TTL).await;
        assert_eq!(pd.active_renewals.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn test_online_pack_admits_queued_source_while_first_source_waits() {
        let release_first = tokio::sync::Notify::new();
        let source_count = ONLINE_SNAPSHOT_REQUEST_CONCURRENCY + 1;
        let requests = (0..source_count).map(|index| {
            let release_first = &release_first;
            async move {
                if index == 0 {
                    release_first.notified().await;
                } else if index == ONLINE_SNAPSHOT_REQUEST_CONCURRENCY {
                    release_first.notify_one();
                }
                index
            }
        });

        let results = tokio::time::timeout(
            Duration::from_secs(1),
            collect_online_pack_requests(requests),
        )
        .await
        .expect("the last source must be admitted before the first one finishes");
        assert!(results.into_iter().eq(0..source_count));
    }

    #[test]
    fn test_online_pack_preparation_uses_request_limit_independent_of_capture_limit() {
        use std::{convert::Infallible, sync::atomic::AtomicUsize};

        use hyper::{
            Response, Server,
            service::{make_service_fn, service_fn},
        };

        const SOURCE_COUNT: u32 = (ONLINE_SNAPSHOT_REQUEST_CONCURRENCY * 2) as u32;

        let runtime = Arc::new(Runtime::new().unwrap());
        let pd_client = Arc::new(TestPdClient::new(1, false));
        pd_client.set_keyspace_gc_scopes((1..=SOURCE_COUNT + 1).map(|id| (id, true)));
        pd_client.set_bootstrap(true);
        // Every source and its end boundary already has its own Region.
        runtime.block_on(async {
            for id in 1..=SOURCE_COUNT + 1 {
                let (start, end) = ApiV2::get_keyspace_range_by_id(id);
                let (region, leader) = source_region_with_version(
                    id as u64,
                    id as u64 + 5,
                    &Key::from_raw(&start).into_encoded(),
                    &Key::from_raw(&end).into_encoded(),
                );
                pd_client.add_region(&region);
                pd_client
                    .region_heartbeat(
                        1,
                        region,
                        leader,
                        pd_client::RegionStat::default(),
                        None,
                        None,
                    )
                    .await
                    .unwrap();
            }
        });

        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let installed = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(tokio::sync::Barrier::new(
            ONLINE_SNAPSHOT_REQUEST_CONCURRENCY,
        ));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let observed_peak = peak.clone();
        let observed_installed = installed.clone();
        let make_service = make_service_fn(move |_| {
            let active = active.clone();
            let peak = peak.clone();
            let installed = installed.clone();
            let barrier = barrier.clone();
            async move {
                Ok::<_, Infallible>(service_fn(move |request: Request<Body>| {
                    let active = active.clone();
                    let peak = peak.clone();
                    let installed = installed.clone();
                    let barrier = barrier.clone();
                    async move {
                        if request.method() == http::Method::GET {
                            return Ok::<_, Infallible>(Response::new(Body::from("[]")));
                        }
                        let body = hyper::body::to_bytes(request.into_body()).await.unwrap();
                        let rule: pd_client::pd_control::LabelRule =
                            serde_json::from_slice(&body).unwrap();
                        assert_eq!(rule.labels[0].value, "deny");
                        let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(current, Ordering::SeqCst);
                        assert!(current <= ONLINE_SNAPSHOT_REQUEST_CONCURRENCY);
                        // Fill the request limit before releasing each wave.
                        // A capture limit of one must not serialize preparation.
                        let overlapped =
                            tokio::time::timeout(Duration::from_secs(3), barrier.wait())
                                .await
                                .is_ok();
                        active.fetch_sub(1, Ordering::SeqCst);
                        if overlapped {
                            installed.fetch_add(1, Ordering::SeqCst);
                        }
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(if overlapped { 200 } else { 500 })
                                .body(Body::from(r#""ok""#))
                                .unwrap(),
                        )
                    }
                }))
            }
        });
        let server = runtime.spawn(async move {
            Server::from_tcp(listener)
                .unwrap()
                .serve(make_service)
                .await
                .unwrap();
        });
        let mut pd_control = PdControl::new(
            pd_client::Config::new(vec![format!("http://{address}")]),
            pd_client.get_security_mgr(),
        )
        .unwrap();
        pd_control.set_timeout(Duration::from_secs(5));
        let names = (1..=SOURCE_COUNT)
            .rev()
            .map(|id| format!("ks{id}"))
            .collect::<Vec<_>>();
        let config = RestoreConfig {
            online_snapshot_capture_concurrency: 1,
            ..RestoreConfig::default_for_test()
        };
        let sources = prepare_online_pack_sources(
            &names,
            pd_client,
            pd_control,
            runtime.clone(),
            &config,
            RestoreDeadline::after(Duration::from_secs(10)).unwrap(),
        )
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(
            observed_peak.load(Ordering::SeqCst),
            ONLINE_SNAPSHOT_REQUEST_CONCURRENCY
        );
        assert_eq!(
            observed_installed.load(Ordering::SeqCst),
            SOURCE_COUNT as usize
        );
        for (source, id) in sources.iter().zip((1..=SOURCE_COUNT).rev()) {
            assert_eq!(source.keyspace.get_id(), id);
            assert_eq!(source.initial_versions.len(), 1);
            assert_eq!(source.regions.len(), 1);
            assert_eq!(source.regions[0].0.get_id(), id as u64);
            assert_eq!(source.initial_versions[0].id, id as u64);
            assert_eq!(source.initial_versions[0].version, id as u64 + 5);
            source.scheduling_guard.check_healthy().unwrap();
        }
        drop(sources);
        server.abort();
    }

    #[test]
    fn test_online_pack_publication_allows_source_config_updates() {
        let mut expected = KeyspaceMeta::default();
        expected.set_id(1);
        expected.set_name("ks1".into());
        expected.set_state(kvproto::keyspacepb::KeyspaceState::Enabled);
        expected
            .mut_config()
            .insert("gc_life_time".into(), "600".into());
        let mut current = expected.clone();
        current
            .mut_config()
            .insert("gc_life_time".into(), "1200".into());
        current.set_state_changed_at(expected.get_state_changed_at() + 1);
        validate_online_pack_source_for_publication(&expected, &current).unwrap();
        assert_ne!(expected, current);
    }

    #[test]
    fn test_online_pack_publication_rejects_source_identity_or_state_changes() {
        use kvproto::keyspacepb::KeyspaceState;

        let mut expected = KeyspaceMeta::default();
        expected.set_id(1);
        expected.set_name("ks1".into());
        expected.set_state(KeyspaceState::Enabled);
        for (id, name, state) in [
            (2, "ks1", KeyspaceState::Enabled),
            (1, "other", KeyspaceState::Enabled),
            (1, "ks1", KeyspaceState::Disabled),
            (1, "ks1", KeyspaceState::Archived),
            (1, "ks1", KeyspaceState::Tombstone),
        ] {
            let mut current = expected.clone();
            current.set_id(id);
            current.set_name(name.into());
            current.set_state(state);
            let error =
                validate_online_pack_source_for_publication(&expected, &current).unwrap_err();
            assert!(
                error.to_string().contains("identity or state changed"),
                "{error}"
            );
        }
    }

    #[test]
    fn test_online_snapshot_concurrency_must_be_positive() {
        assert_eq!(
            validate_online_snapshot_concurrency(
                "capture",
                crate::restore::DEFAULT_ONLINE_SNAPSHOT_CAPTURE_CONCURRENCY
            )
            .unwrap(),
            32
        );
        assert_eq!(
            validate_online_snapshot_concurrency(
                "placement",
                crate::restore::DEFAULT_ONLINE_SNAPSHOT_PLACEMENT_CONCURRENCY,
            )
            .unwrap(),
            64
        );
        validate_online_snapshot_concurrency("capture", 0).unwrap_err();
        validate_online_snapshot_concurrency("placement", 0).unwrap_err();
    }

    #[test]
    fn test_guarded_wait_stops_when_any_schedule_lease_expires() {
        let runtime = Runtime::new().unwrap();
        let source_guard = RestoreScheduleGuardState::with_valid_until_for_test(
            std::time::Instant::now() + Duration::from_secs(10),
        );
        let target_guard = RestoreScheduleGuardState::with_valid_until_for_test(
            std::time::Instant::now() + Duration::from_millis(20),
        );
        let started_at = std::time::Instant::now();

        let err = runtime
            .block_on(wait_while_schedule_guards_healthy(
                &[source_guard, target_guard],
                std::future::pending::<Result<()>>(),
            ))
            .unwrap_err();

        assert!(err.to_string().contains("lease expired"), "{err:?}");
        assert!(started_at.elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn test_guarded_wait_rejects_success_when_guard_expires_at_completion() {
        let guard = RestoreScheduleGuardState::with_valid_until_for_test(
            std::time::Instant::now() + Duration::from_secs(60),
        );
        let err = wait_while_schedule_guards_healthy(std::slice::from_ref(&guard), async {
            guard.expire_for_test();
            Ok::<_, Error>(())
        })
        .await
        .unwrap_err();
        assert!(err.to_string().contains("lease expired"), "{err:?}");
    }

    fn source_region(id: u64, start: &[u8], end: &[u8]) -> (Region, Peer) {
        let mut peer = Peer::default();
        peer.set_id(id);
        peer.set_store_id(1);
        let mut region = Region::default();
        region.set_id(id);
        region.set_start_key(start.to_vec());
        region.set_end_key(end.to_vec());
        region.mut_peers().push(peer.clone());
        (region, peer)
    }

    fn source_region_with_version(
        id: u64,
        version: u64,
        start: &[u8],
        end: &[u8],
    ) -> (Region, Peer) {
        let (mut region, peer) = source_region(id, start, end);
        region.mut_region_epoch().set_version(version);
        (region, peer)
    }

    fn versions(regions: &[(Region, Peer)]) -> Vec<SourceRegionVersion> {
        regions
            .iter()
            .map(|(region, _)| SourceRegionVersion::from(region))
            .collect()
    }

    #[test]
    fn test_online_pack_validates_unordered_capture_versions_against_baseline() {
        let baseline = versions(&[
            source_region_with_version(1, 7, b"a", b"m"),
            source_region_with_version(2, 11, b"m", b"z"),
        ]);
        let snapshot = |(region, leader)| OnlineSnapshotShard::<Vec<u8>> {
            region,
            leader,
            change_set: ChangeSet::default(),
            mem_table_data: vec![],
        };
        // Capture order is arbitrary; valid split children remain acceptable.
        let mut captured = vec![
            snapshot(source_region_with_version(2, 11, b"m", b"z")),
            snapshot(source_region_with_version(1, 8, b"f", b"m")),
            snapshot(source_region_with_version(3, 8, b"a", b"f")),
        ];
        validate_captured_source_versions(&baseline, &captured).unwrap();

        // A RestoreShard reflected in any capture must fail without consulting PD
        // again.
        captured[0].region.mut_region_epoch().set_version(12);
        let err = validate_captured_source_versions(&baseline, &captured).unwrap_err();
        assert!(err.to_string().contains("RestoreShard"), "{err:?}");
        assert!(err.to_string().contains("Region 2:12"), "{err:?}");

        captured.pop();
        validate_captured_source_versions(&baseline, &captured)
            .expect_err("incomplete captured coverage");
    }

    #[tokio::test]
    async fn test_source_operator_drain_waits_for_all_kinds_on_source_regions() {
        use std::{convert::Infallible, net::TcpListener, sync::atomic::AtomicUsize};

        use hyper::{
            Response, Server,
            service::{make_service_fn, service_fn},
        };

        let keyspace_id = 42;
        let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
        let start = Key::from_raw(&start).into_encoded();
        let end = Key::from_raw(&end).into_encoded();
        let (region, leader) = source_region(1, &start, &end);
        let pd_client = TestPdClient::new(1, false);
        pd_client.set_bootstrap(true);
        pd_client.add_region(&region);
        pd_client
            .region_heartbeat(
                1,
                region,
                leader,
                pd_client::RegionStat::default(),
                None,
                None,
            )
            .await
            .unwrap();

        // Use the wire values for PD's merge, region, and affinity operators.
        for kind in [4, 128, 2] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let endpoint = listener.local_addr().unwrap().to_string();
            let requests = Arc::new(AtomicUsize::new(0));
            let observed_requests = requests.clone();
            let service = make_service_fn(move |_| {
                let requests = observed_requests.clone();
                async move {
                    Ok::<_, Infallible>(service_fn(move |request: Request<Body>| {
                        assert_eq!(request.method(), http::Method::GET);
                        assert_eq!(request.uri().path(), "/pd/api/v1/operators");
                        assert_eq!(request.uri().query(), Some("object=1"));
                        let request_index = requests.fetch_add(1, Ordering::SeqCst);
                        let operator = |region_id| {
                            serde_json::json!({
                                "desc": "operator", "brief": "pending", "region_id": region_id,
                                "region_epoch": {"conf_ver": 1, "version": 1}, "kind": kind,
                            })
                        };
                        let mut operators = vec![operator(99)];
                        // The source operator is active during discovery and the first poll.
                        if request_index < 2 {
                            operators.push(operator(1));
                        }
                        std::future::ready(Ok::<_, Infallible>(Response::new(Body::from(
                            serde_json::to_vec(&operators).unwrap(),
                        ))))
                    }))
                }
            });
            let server = tokio::spawn(Server::from_tcp(listener).unwrap().serve(service));
            let pd_control = PdControl::new(
                pd_client::Config::new(vec![endpoint]),
                Arc::new(SecurityManager::new(&Default::default()).unwrap()),
            )
            .unwrap();
            let timeout = Duration::from_secs(10);
            let guard = RestoreScheduleGuardState::with_valid_until_for_test(
                std::time::Instant::now() + timeout,
            );
            let regions = scan_source_regions_after_operator_drain(
                &pd_client,
                &pd_control,
                keyspace_id,
                &guard,
                RestoreDeadline::after(timeout).unwrap(),
                timeout,
            )
            .await
            .unwrap();
            server.abort();

            assert_eq!(regions.len(), 1);
            assert_eq!(regions[0].0.get_id(), 1);
            assert_eq!(
                requests.load(Ordering::SeqCst),
                3,
                "PD operator kind {kind}"
            );
        }
    }

    #[test]
    fn test_source_region_version_transition_detects_restore_shard() {
        let initial = vec![
            source_region_with_version(1, 7, b"a", b"m"),
            source_region_with_version(2, 11, b"m", b"z"),
        ];
        let current = vec![
            source_region_with_version(1, 8, b"a", b"m"),
            source_region_with_version(2, 11, b"m", b"z"),
        ];

        let err =
            validate_source_region_version_transition(&versions(&initial), &versions(&current))
                .unwrap_err();
        assert!(err.to_string().contains("RestoreShard"), "{err:?}");
        assert!(err.to_string().contains("Region 1:7"), "{err:?}");
        assert!(err.to_string().contains("Region 1:8"), "{err:?}");
    }

    #[test]
    fn test_source_region_version_transition_ignores_leader_change() {
        let initial = vec![source_region_with_version(1, 7, b"a", b"z")];
        let mut current = initial.clone();
        current[0].1.set_id(99);
        current[0].1.set_store_id(9);

        validate_source_region_version_transition(&versions(&initial), &versions(&current))
            .unwrap();
    }

    #[test]
    fn test_source_region_version_transition_accepts_batch_split() {
        let initial = vec![
            source_region_with_version(1, 5, b"a", b"g"),
            source_region_with_version(2, 7, b"g", b"t"),
            source_region_with_version(3, 11, b"t", b"z"),
        ];
        let current = vec![
            source_region_with_version(1, 5, b"a", b"g"),
            source_region_with_version(4, 9, b"g", b"m"),
            source_region_with_version(5, 9, b"m", b"q"),
            source_region_with_version(2, 9, b"q", b"t"),
            source_region_with_version(3, 11, b"t", b"z"),
        ];

        validate_source_region_version_transition(&versions(&initial), &versions(&current))
            .unwrap();
    }

    #[test]
    fn test_source_region_version_transition_rejects_merge() {
        let initial = vec![
            source_region_with_version(1, 7, b"a", b"m"),
            source_region_with_version(2, 11, b"m", b"z"),
        ];
        let current = vec![source_region_with_version(2, 12, b"a", b"z")];

        let err =
            validate_source_region_version_transition(&versions(&initial), &versions(&current))
                .unwrap_err();
        assert!(
            err.to_string().contains("RestoreShard or a merge"),
            "{err:?}"
        );
    }

    #[test]
    fn test_source_region_version_transition_rejects_second_split_generation() {
        let initial = vec![source_region_with_version(1, 7, b"a", b"z")];
        let first_split = vec![
            source_region_with_version(2, 8, b"a", b"m"),
            source_region_with_version(1, 8, b"m", b"z"),
        ];
        let second_split = vec![
            source_region_with_version(3, 9, b"a", b"g"),
            source_region_with_version(2, 9, b"g", b"m"),
            source_region_with_version(1, 8, b"m", b"z"),
        ];

        validate_source_region_version_transition(&versions(&initial), &versions(&first_split))
            .unwrap();
        let err = validate_source_region_version_transition(
            &versions(&initial),
            &versions(&second_split),
        )
        .unwrap_err();
        assert!(err.to_string().contains("expected version 9"), "{err:?}");
        assert!(err.to_string().contains("got 8"), "{err:?}");
    }

    #[test]
    fn test_source_region_version_transition_rejects_split_with_extra_increment() {
        let initial = vec![source_region_with_version(1, 7, b"a", b"z")];
        let current = vec![
            source_region_with_version(2, 8, b"a", b"m"),
            source_region_with_version(1, 9, b"m", b"z"),
        ];

        let err =
            validate_source_region_version_transition(&versions(&initial), &versions(&current))
                .unwrap_err();
        assert!(err.to_string().contains("expected version 8"), "{err:?}");
        assert!(err.to_string().contains("got 9"), "{err:?}");
    }

    #[test]
    fn test_same_source_region_layout_ignores_version_change() {
        let previous = vec![source_region_with_version(1, 7, b"a", b"z")];
        let current = vec![source_region_with_version(1, 8, b"a", b"z")];

        assert!(has_same_source_region_layout(&previous, &current));
    }

    #[tokio::test]
    async fn test_scan_source_regions_paginates_pd_requests() {
        let keyspace_id = 42;
        let region_count = crate::restore_keyspace::SCAN_REGION_BATCH_SIZE + 1;
        let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
        let mut boundaries = Vec::with_capacity(region_count + 1);
        boundaries.push(Key::from_raw(&start).into_encoded());
        for index in 1..region_count {
            let mut key = start.clone();
            key.extend_from_slice(&(index as u16).to_be_bytes());
            boundaries.push(Key::from_raw(&key).into_encoded());
        }
        boundaries.push(Key::from_raw(&end).into_encoded());

        let pd_client = TestPdClient::new(1, false);
        pd_client.set_bootstrap(true);
        for index in 0..region_count {
            let mut leader = Peer::default();
            leader.set_id(index as u64 + 1);
            leader.set_store_id(1);
            let mut region = Region::default();
            region.set_id(index as u64 + 1);
            region.set_start_key(boundaries[index].clone());
            region.set_end_key(boundaries[index + 1].clone());
            region.mut_peers().push(leader.clone());
            pd_client.add_region(&region);
            pd_client
                .region_heartbeat(
                    1,
                    region,
                    leader,
                    pd_client::RegionStat::default(),
                    None,
                    None,
                )
                .await
                .unwrap();
        }

        let regions = scan_source_regions(&pd_client, keyspace_id).await.unwrap();
        assert_eq!(regions.len(), region_count);
        assert_eq!(regions.first().unwrap().0.get_start_key(), boundaries[0]);
        assert_eq!(
            regions.last().unwrap().0.get_end_key(),
            boundaries[region_count]
        );
    }

    #[test]
    fn test_select_files_to_retain_is_typed_and_deduplicated() {
        let file = |id, ftype| TableFile {
            id,
            ftype,
            shard_id: 1,
            size: 10,
        };
        let target = vec![
            file(1, FileType::Sst),
            file(1, FileType::Sst),
            file(1, FileType::Blob),
            file(2, FileType::TxnChunk),
        ];
        let source = HashSet::from([(FileType::Sst, 1), (FileType::TxnChunk, 2)]);

        let retained = select_files_to_retain(target, &source);
        assert_eq!(retained.len(), 1);
        assert_eq!(retained[0].id, 1);
        assert_eq!(retained[0].ftype, FileType::Blob);
    }
}
