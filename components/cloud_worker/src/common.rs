// Copyright 2023 PingCAP, Inc.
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

use std::{
    borrow::Cow,
    collections::HashMap,
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use http::{Response, StatusCode, header};
use hyper::Body;
use kvengine::{context::IaCtx, table::Error as TableError};
use tikv_util::{
    memory::{MemoryLimiter, MemoryLimiterGuard},
    warn,
};

/// One upload charge, including endpoint attribution. Payload owners must drop
/// before releasing their charge; never wait for quota with a partial build.
pub(crate) struct UploadMemoryReservation {
    // Fields drop in declaration order: attribution remains charged until the
    // underlying quota has actually been released.
    guard: MemoryLimiterGuard,
    metric: UploadReservedBytes,
    endpoint: &'static str,
    ia_ctx: IaCtx,
}

struct UploadReservedBytes {
    bytes: usize,
    gauge: prometheus::IntGauge,
}

impl UploadMemoryReservation {
    /// Check shared usage before receiving the body, even though no bytes are
    /// reserved yet. Completed responses can push usage above capacity.
    pub(crate) async fn new(
        limiter: &MemoryLimiter,
        endpoint: &'static str,
        ia_ctx: &IaCtx,
    ) -> Result<Self, Response<Body>> {
        let guard = match limiter.acquire(0) {
            Ok(guard) => guard,
            Err(_) => Self::acquire_from_ia(ia_ctx, limiter, 0, endpoint, "memory_receive").await?,
        };
        Ok(Self {
            guard,
            metric: UploadReservedBytes {
                bytes: 0,
                gauge: crate::metrics::UPLOAD_RESERVED_BYTES.with_label_values(&[endpoint]),
            },
            endpoint,
            ia_ctx: ia_ctx.clone(),
        })
    }

    pub(crate) async fn try_grow_to(
        &mut self,
        total: usize,
        reason: &'static str,
    ) -> Result<(), Response<Body>> {
        self.try_resize_to(total.max(self.metric.bytes), reason)
            .await
    }

    /// Release up to `bytes` of the held charge after its payload owner has
    /// dropped.
    pub(crate) fn try_release(&mut self, bytes: usize) {
        let bytes = bytes.min(self.metric.bytes);
        drop(self.guard.split(bytes as u64));
        self.metric.gauge.sub(bytes as i64);
        self.metric.bytes -= bytes;
    }

    /// Resize the charge to exactly `total`, preserving it if growth fails.
    /// On failed growth, IA can reclaim idle cache and reserve the delta in
    /// one pass, without waiting for pinned readers or other requests.
    /// Payload owners must drop before reducing their charge.
    pub(crate) async fn try_resize_to(
        &mut self,
        total: usize,
        reason: &'static str,
    ) -> Result<(), Response<Body>> {
        if total == self.metric.bytes {
            return Ok(());
        }
        if total > i64::MAX as usize {
            return Err(Self::reject(self.endpoint, reason));
        }
        if self.guard.try_resize_to(total as u64).is_err() {
            // An impossible target must not evict useful cache entries.
            let limiter = self.guard.limiter();
            if total as u64 > limiter.capacity() {
                return Err(Self::reject(self.endpoint, reason));
            }
            let delta = (total - self.metric.bytes) as u64;
            let growth =
                Self::acquire_from_ia(&self.ia_ctx, limiter, delta, self.endpoint, reason).await?;
            self.guard.merge(growth);
        }
        self.metric
            .gauge
            .add(total as i64 - self.metric.bytes as i64);
        self.metric.bytes = total;
        Ok(())
    }

    async fn acquire_from_ia(
        ia_ctx: &IaCtx,
        limiter: &MemoryLimiter,
        bytes: u64,
        endpoint: &'static str,
        reason: &'static str,
    ) -> Result<MemoryLimiterGuard, Response<Body>> {
        let IaCtx::Enabled(manager, _) = ia_ctx else {
            return Err(Self::reject(endpoint, reason));
        };
        manager.acquire_memory(bytes, limiter).await.map_err(|err| {
            if !matches!(err, TableError::MemoryLimitExceeded(_)) {
                warn!("reclaim IA memory for shared admission failed";
                    "endpoint" => endpoint,
                    "reason" => reason,
                    "err" => ?err);
            }
            Self::reject(endpoint, reason)
        })
    }

    pub(crate) fn reject(endpoint: &'static str, reason: &'static str) -> Response<Body> {
        crate::metrics::UPLOAD_REJECTIONS_COUNTER_VEC
            .with_label_values(&[endpoint, reason])
            .inc();
        make_response(StatusCode::SERVICE_UNAVAILABLE, reason)
    }
}

impl Drop for UploadReservedBytes {
    fn drop(&mut self) {
        self.gauge.sub(self.bytes as i64);
    }
}

pub(crate) fn get_param<T: FromStr>(
    query_pairs: &HashMap<Cow<'_, str>, Cow<'_, str>>,
    name: &str,
) -> Option<T> {
    query_pairs.get(name).and_then(|x| T::from_str(x).ok())
}

pub(crate) fn make_response<T>(status_code: StatusCode, message: T) -> Response<Body>
where
    T: Into<Body>,
{
    Response::builder()
        .status(status_code)
        .body(message.into())
        .unwrap()
}

/// Returns 400 and records one rejection using bounded endpoint/reason labels.
pub(crate) fn reject_upload(
    endpoint: &'static str,
    reason: &'static str,
    message: impl Into<String>,
) -> Response<Body> {
    crate::metrics::UPLOAD_REJECTIONS_COUNTER_VEC
        .with_label_values(&[endpoint, reason])
        .inc();
    make_response(StatusCode::BAD_REQUEST, message.into())
}

pub(crate) fn make_json_response<T>(status_code: StatusCode, resp: &T) -> Response<Body>
where
    T: ?Sized + serde::Serialize,
{
    let json = serde_json::to_string(resp).unwrap();
    Response::builder()
        .status(status_code)
        .header(header::CONTENT_TYPE, "application/json")
        .body(json.into())
        .unwrap()
}

pub struct RunningController(Arc<AtomicBool>);

impl Default for RunningController {
    fn default() -> Self {
        Self(Arc::new(AtomicBool::new(true)))
    }
}

impl RunningController {
    pub fn stop(&self) {
        self.0.store(false, Ordering::Release);
    }

    pub fn handle(&self) -> Running {
        Running(self.0.clone())
    }
}

impl Drop for RunningController {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Clone)]
pub struct Running(Arc<AtomicBool>);

impl Running {
    pub fn get(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use kvengine::{
        dfs::{Dfs, FileType, InMemFs, Options},
        ia::{
            types::{FileSegmentIdent, SegmentHandle},
            util::IaConfig,
        },
    };
    use tikv_util::config::{ReadableDuration, ReadableSize};

    use super::*;

    struct MemoryStoreFixture {
        ia_ctx: IaCtx,
        limiter: MemoryLimiter,
        fs: Arc<InMemFs>,
        runtime: tokio::runtime::Runtime,
        _dir: tempfile::TempDir,
    }

    impl MemoryStoreFixture {
        fn new() -> Self {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let dir = tempfile::TempDir::new().unwrap();
            let config = crate::Config {
                data_dir: dir.path().to_str().unwrap().into(),
                ia_segment_store: crate::IaSegmentStore::Memory,
                ia: IaConfig {
                    mem_cap: ReadableSize(4).into(),
                    memory_main_queue_cap: ReadableSize(60).into(),
                    segment_size: 1,
                    freq_update_interval: ReadableDuration::millis(0),
                    ..Default::default()
                },
                ..Default::default()
            };
            let fs = Arc::new(InMemFs::new());
            let limiter = MemoryLimiter::new(64, None);
            let ia_ctx =
                crate::create_ia_ctx(&config, fs.clone(), runtime.handle(), &limiter).unwrap();
            Self {
                ia_ctx,
                limiter,
                fs,
                runtime,
                _dir: dir,
            }
        }

        async fn warm_cache(&self) -> Vec<SegmentHandle> {
            let IaCtx::Enabled(manager, _) = &self.ia_ctx else {
                panic!("expected memory store");
            };
            let mut handles = Vec::new();
            for id in 1..=48 {
                self.fs
                    .create(id, Bytes::from_static(b"x"), Options::default())
                    .await
                    .unwrap();
                // Promote entries so the small queue cannot trim this backing.
                for _ in 0..3 {
                    let handle = manager
                        .get_segment_handle(
                            FileSegmentIdent::new(id, 0, 1),
                            FileType::Sst,
                            None,
                            true,
                            true,
                        )
                        .await
                        .unwrap();
                    manager.flush_tasks(Duration::from_secs(5)).await.unwrap();
                    handles.push(handle);
                }
            }
            assert_eq!(self.limiter.used(), 48);
            handles
        }

        async fn reservation(&self) -> UploadMemoryReservation {
            let mut memory = UploadMemoryReservation::new(&self.limiter, "txn_chunk", &self.ia_ctx)
                .await
                .unwrap();
            memory.metric.gauge =
                prometheus::IntGauge::new("test_upload_reserved_bytes", "test").unwrap();
            memory
        }
    }

    #[test]
    fn test_ia_acquire_memory_preserves_fifo_shortfall() {
        let fixture = MemoryStoreFixture::new();
        let IaCtx::Enabled(manager, _) = &fixture.ia_ctx else {
            panic!("expected memory store");
        };
        let _occupied = fixture.limiter.acquire(60).unwrap();
        fixture.runtime.block_on(async {
            // Early rejection reports the request size; FIFO reports the shortfall.
            for (bytes, expected) in [(65, 65), (8, 4)] {
                assert!(fixture.limiter.acquire(bytes).is_err());
                assert!(matches!(
                    manager.acquire_memory(bytes, &fixture.limiter).await,
                    Err(TableError::MemoryLimitExceeded(reported)) if reported == expected
                ));
            }
        });
    }

    #[test]
    fn test_initial_upload_admission_reclaims_idle_cache_above_capacity() {
        let fixture = MemoryStoreFixture::new();
        fixture.runtime.block_on(async {
            drop(fixture.warm_cache().await);
            // Completed coprocessor responses charge their backing unconditionally.
            let response_charge = fixture.limiter.charge(24);
            assert_eq!(fixture.limiter.used(), 72);

            let mut memory = fixture.reservation().await;
            assert_eq!(fixture.limiter.used(), 64);
            assert_eq!(memory.metric.gauge.get(), 0);
            memory.try_grow_to(8, "memory_receive").await.unwrap();
            assert_eq!(fixture.limiter.used(), 64);
            assert_eq!(memory.metric.gauge.get(), 8);
            drop(memory);
            assert_eq!(fixture.limiter.used(), 56);
            drop(response_charge);
            assert_eq!(fixture.limiter.used(), 32);
        });
    }

    #[test]
    fn test_initial_upload_admission_rejects_pinned_cache_above_capacity() {
        let fixture = MemoryStoreFixture::new();
        fixture.runtime.block_on(async {
            let pinned = fixture.warm_cache().await;
            let response_charge = fixture.limiter.charge(24);

            let admission = tokio::time::timeout(
                Duration::from_secs(5),
                UploadMemoryReservation::new(&fixture.limiter, "txn_chunk", &fixture.ia_ctx),
            )
            .await
            .expect("admission must not wait for pinned readers");
            let Err(response) = admission else {
                panic!("pinned cache cannot free quota");
            };
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                hyper::body::to_bytes(response.into_body()).await.unwrap(),
                "memory_receive"
            );
            assert_eq!(fixture.limiter.used(), 72);
            drop(response_charge);
            assert_eq!(fixture.limiter.used(), 48);
            drop(pinned);
        });
    }

    #[test]
    fn test_upload_reservation_reclaims_idle_cache_for_each_growth_phase() {
        for reason in ["memory_receive", "memory_build", "memory_finish"] {
            let fixture = MemoryStoreFixture::new();
            fixture.runtime.block_on(async {
                drop(fixture.warm_cache().await);
                let mut memory = fixture.reservation().await;
                memory.try_grow_to(8, "memory_receive").await.unwrap();
                assert_eq!(fixture.limiter.used(), 56);

                // Impossible targets reject without evicting otherwise useful cache.
                assert!(memory.try_grow_to(65, reason).await.is_err());
                assert_eq!(fixture.limiter.used(), 56);
                assert_eq!(memory.metric.gauge.get(), 8);

                // Growth needs sixteen bytes from idle cache, not a fresh full charge.
                memory.try_grow_to(32, reason).await.unwrap();
                assert_eq!(fixture.limiter.used(), 64);
                assert_eq!(memory.metric.gauge.get(), 32);
                memory.try_resize_to(16, "memory_finish").await.unwrap();
                assert_eq!(fixture.limiter.used(), 48);
                assert_eq!(memory.metric.gauge.get(), 16);
                drop(memory);
                assert_eq!(fixture.limiter.used(), 32);
                drop(fixture.limiter.acquire(32).unwrap());
            });
        }
    }

    #[test]
    fn test_concurrent_upload_growth_reserves_distinct_quota_before_fifo_replies() {
        let fixture = MemoryStoreFixture::new();
        let IaCtx::Enabled(manager, _) = &fixture.ia_ctx else {
            panic!("expected memory store");
        };
        fixture.runtime.block_on(async {
            drop(fixture.warm_cache().await);
            let mut first = fixture.reservation().await;
            let mut second = fixture.reservation().await;
            first.try_grow_to(8, "memory_receive").await.unwrap();
            second.try_grow_to(8, "memory_receive").await.unwrap();
            assert_eq!(fixture.limiter.used(), 64);

            {
                // Queue both growth requests before the FIFO can evict anything.
                let paused = manager.pause_fifo().unwrap();
                let mut first_growth = std::pin::pin!(first.try_grow_to(24, "memory_build"));
                let mut second_growth = std::pin::pin!(second.try_grow_to(24, "memory_build"));
                assert!(futures::poll!(&mut first_growth).is_pending());
                assert!(futures::poll!(&mut second_growth).is_pending());
                drop(paused);

                // Both FIFO replies must already own their quota before either
                // growth future is polled again.
                manager.flush_tasks(Duration::from_secs(5)).await.unwrap();
                assert_eq!(fixture.limiter.used(), 64);
                first_growth.await.unwrap();
                second_growth.await.unwrap();
            }

            assert_eq!(first.metric.gauge.get(), 24);
            assert_eq!(second.metric.gauge.get(), 24);
            drop(first);
            assert_eq!(fixture.limiter.used(), 40);
            drop(second);
            assert_eq!(fixture.limiter.used(), 16);
            drop(fixture.limiter.acquire(48).unwrap());
        });
    }

    #[test]
    fn test_upload_reservation_rejects_pinned_cache_without_losing_existing_charge() {
        let fixture = MemoryStoreFixture::new();
        fixture.runtime.block_on(async {
            let pinned = fixture.warm_cache().await;
            let mut memory = fixture.reservation().await;
            memory.try_grow_to(8, "memory_receive").await.unwrap();

            // A bounded reclaim must finish even while all backing remains pinned.
            let response = tokio::time::timeout(
                Duration::from_secs(5),
                memory.try_grow_to(32, "memory_build"),
            )
            .await
            .unwrap()
            .unwrap_err();
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                hyper::body::to_bytes(response.into_body()).await.unwrap(),
                "memory_build"
            );
            assert_eq!(fixture.limiter.used(), 56);
            assert_eq!(memory.metric.gauge.get(), 8);

            // Evicted backing releases its quota only after its readers drop.
            drop(pinned);
            assert_eq!(fixture.limiter.used(), 8);
            memory.try_grow_to(64, "memory_build").await.unwrap();
            assert_eq!(memory.metric.gauge.get(), 64);
            let gauge = memory.metric.gauge.clone();
            drop(memory);
            assert_eq!(gauge.get(), 0);
            assert_eq!(fixture.limiter.used(), 0);
            drop(fixture.limiter.acquire(64).unwrap());
        });
    }

    #[tokio::test]
    async fn test_upload_reservation_release_updates_quota_and_attribution() {
        let limiter = MemoryLimiter::new(1024, None);
        let mut memory = UploadMemoryReservation::new(
            &limiter,
            "txn_chunk",
            &IaCtx::disabled(&Default::default()),
        )
        .await
        .unwrap();
        // Isolate attribution assertions from concurrently running upload tests.
        memory.metric.gauge =
            prometheus::IntGauge::new("test_upload_reserved_bytes", "test").unwrap();
        let gauge = memory.metric.gauge.clone();
        memory.try_grow_to(320, "memory_build").await.unwrap();
        let other = limiter.acquire(704).unwrap();

        // Releasing dropped payload storage never needs additional headroom.
        memory.try_release(192);
        assert_eq!(limiter.used(), 832);
        assert_eq!(gauge.get(), 128);
        let reused = limiter.acquire(192).unwrap();
        memory.try_release(0);
        assert_eq!(limiter.used(), 1024);
        assert_eq!(gauge.get(), 128);
        memory.try_release(usize::MAX);
        assert_eq!(limiter.used(), 896);
        assert_eq!(gauge.get(), 0);
        drop(memory);
        assert_eq!(limiter.used(), 896);
        drop((other, reused));
        assert_eq!(limiter.used(), 0);
    }

    #[tokio::test]
    async fn test_upload_reservation_resize_updates_quota_and_attribution() {
        let limiter = MemoryLimiter::new(1024, None);
        let mut memory = UploadMemoryReservation::new(
            &limiter,
            "txn_chunk",
            &IaCtx::disabled(&Default::default()),
        )
        .await
        .unwrap();
        // Isolate attribution assertions from concurrently running upload tests.
        memory.metric.gauge =
            prometheus::IntGauge::new("test_upload_reserved_bytes", "test").unwrap();
        let gauge = memory.metric.gauge.clone();
        memory.try_grow_to(1024, "memory_receive").await.unwrap();
        memory.try_resize_to(256, "memory_finish").await.unwrap();
        assert_eq!(limiter.used(), 256);
        assert_eq!(gauge.get(), 256);
        let other = limiter.acquire(768).unwrap();
        assert!(memory.try_resize_to(257, "memory_finish").await.is_err());
        assert_eq!(limiter.used(), 1024);
        assert_eq!(gauge.get(), 256);
        memory.try_resize_to(256, "memory_finish").await.unwrap();
        memory.try_grow_to(0, "memory_receive").await.unwrap();
        assert_eq!(gauge.get(), 256);
        drop(other);
        memory.try_resize_to(512, "memory_finish").await.unwrap();
        assert_eq!(limiter.used(), 512);
        assert_eq!(gauge.get(), 512);
        assert!(
            memory
                .try_resize_to(i64::MAX as usize + 1, "memory_finish")
                .await
                .is_err()
        );
        assert_eq!(limiter.used(), 512);
        assert_eq!(gauge.get(), 512);
        memory.try_resize_to(0, "memory_finish").await.unwrap();
        assert_eq!(limiter.used(), 0);
        assert_eq!(gauge.get(), 0);
        memory.try_grow_to(128, "memory_receive").await.unwrap();
        drop(memory);
        assert_eq!(limiter.used(), 0);
        assert_eq!(gauge.get(), 0);
    }
}
